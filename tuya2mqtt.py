import io
import logging
import random
import threading
from time import sleep
from typing import Any
from urllib.parse import urlsplit
import qprompt

import qrcode
import paho.mqtt.client as mqtt
from tuya_sharing import LoginControl, SharingTokenListener, SharingDeviceListener, Manager, CustomerDevice, CustomerApi
from tuya_sharing.mq import SharingMQ, SharingMQConfig
import json
import os.path


class TokenListener(SharingTokenListener):
    def update_token(self, token_info: dict[str, Any]):
        print(f"updated token: {token_info}")
        configJson["token"]["t"] = token_info["t"]
        configJson["token"]["expire_time"] = token_info["expire_time"]
        configJson["token"]["uid"] = token_info["uid"]
        configJson["token"]["access_token"] = token_info["access_token"]
        configJson["token"]["refresh_token"] = token_info["refresh_token"]
        with open('config.json', 'w', encoding='utf-8') as f:
            json.dump(configJson, f, ensure_ascii=False, indent=4)


class ManagerCompat(Manager):
    def refresh_mq(self):
        if self.mq is not None:
            self.mq.stop()
            self.mq = None

        home_ids = [home.id for home in self.user_homes]
        device = [
            device
            for device in self.device_map.values()
            if hasattr(device, "id") and getattr(device, "set_up", False)
        ]

        sharing_mq = SharingMQCompat(self.customer_api, home_ids, device)
        sharing_mq.start()
        sharing_mq.add_message_listener(self.on_message)
        self.mq = sharing_mq


class SharingMQCompat(SharingMQ):
    """Extended SharingMQ class from the Tuya device sharing SDK.

    The extension ensures compatibility a paho-mqtt client version >= 2.1.0.
    It overrides _start method to ensure correct paho.mqtt client calls.

    This code can be removed when a version of tuya-device-sharing with
    https://github.com/tuya/tuya-device-sharing-sdk/pull/25 is available.
    """

    def _start(self, mq_config: SharingMQConfig) -> mqtt.Client:
        """Start the MQTT client."""

        mqttc = mqtt.Client(client_id=mq_config.client_id)
        mqttc.username_pw_set(mq_config.username, mq_config.password)
        mqttc.user_data_set({"mqConfig": mq_config})
        mqttc.on_connect = self._on_connect
        mqttc.on_message = self._on_message
        mqttc.on_subscribe = self._on_subscribe
        mqttc.on_log = self._on_log
        mqttc.on_disconnect = self._on_disconnect

        url = urlsplit(mq_config.url)
        if url.scheme == "ssl":
            mqttc.tls_set()

        mqttc.connect(url.hostname, url.port)

        mqttc.loop_start()
        return mqttc


class DeviceListener(SharingDeviceListener):
    """Device Update Listener."""

    def __init__(
            self,
            manager: Manager,
    ) -> None:
        """Init DeviceListener."""
        self.manager = manager

    def update_device(self, device: CustomerDevice, updated_status_properties: list[str] | None) -> None:
        print(
            f"Received update for device {device.id}: {self.manager.device_map[device.id].status} (updated properties: {updated_status_properties})",
        )
        self.manager.customer_api.refresh_access_token_if_need()
        publish_message(local_mqtt_client, f"{configJson["config"]["mqttTopic"]}/{device.owner_id}/devices/{device.id}/status/raw",
                        f"{self.manager.device_map[device.id].status}")
        for k,v in self.manager.device_map[device.id].status.items():
            print(f"\t{k}: {v}")
            publish_message(local_mqtt_client, f"{configJson["config"]["mqttTopic"]}/{device.owner_id}/devices/{device.id}/status/{k}", f"{v}")

    def add_device(self, device: CustomerDevice) -> None:
        """Add device added listener."""
        print(
            f"Add device { device.id}: { device.status} (function: {device.function}, status range: {device.status_range})"
        )
        self.manager.mq.subscribe_device(device.id, device)

    def remove_device(self, device_id: str) -> None:
        """Add device removed listener."""
        print(
            f"Removed device {device_id}",
        )
        # dev_unsubscribe = self.manager.device_map.pop(device_id)
        # self.manager.mq.un_subscribe_device(device_id, dev_unsubscribe.support_local)

def refresh_token(mgr: ManagerCompat):
        """Refresh token."""
        while(True):
            mgr.customer_api.refresh_access_token_if_need()
            print("Refreshing token")
            sleep(100)
def local_mqtt_connect():
    """Connect to local MQTT server."""
    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            print("Connected to local MQTT Broker!")
        else:
            print("Failed to connect to local broker, return code %d\n", rc)

    def on_message(client, userdata, message):
        print(f"Message from local MQTT Broker: {message.topic} {message.payload.decode()} ")

    client_id = f'tuya2mqtt-{random.randint(0, 1000)}'
    local_client = mqtt.Client(client_id)
    local_client.on_connect = on_connect
    local_client.on_message = on_message
    local_client.connect(configJson["config"]["mqttServer"], int(configJson["config"]["mqttPort"]))
    return local_client

def publish_message(client, topic: str, message: str) -> None:
    """Publish message to topic."""
    result, count = client.publish(topic, message, qos=0, retain=True)
    # print(f"Publish result: {result}")
def subscribe_message(client: mqtt.Client, device):
    def on_message(client, userdata, msg):
        try:
            message = json.loads(msg.payload.decode())
            device_id = msg.topic.split("/")[-2]
            print(f"Received `{message}` from `{msg.topic}` topic")
            for key, value in message.items():
                # if value:
                #     value = True
                try:
                    manager.send_commands(device_id, [{"code": key, "value": value}])
                except Exception as e:
                    print(f"Failed to send `{key}`: {e}")
        except Exception as e:
            print(f"Failed to parse json : {e}")

    client.subscribe(f"{configJson["config"]["mqttTopic"]}/{device.owner_id}/devices/{device.id}/set")
    client.on_message = on_message

# logger = logging.getLogger(__name__)
# logging.basicConfig(level=logging.DEBUG)
# logger.debug("435")
if os.path.isfile("config.json"):
    with open("config.json") as json_file:
        configJson = json.load(json_file)
        if 'token' not in configJson:
            res = LoginControl().qr_code("HA_3y9q4ak7g4ephrvke", "haauthorize", configJson["config"]["clientId"])
            qr = qrcode.QRCode()
            qr.add_data(f"tuyaSmart--qrLogin?token={res["result"]["qrcode"]}")
            f = io.StringIO()
            qr.print_ascii(out=f)
            f.seek(0)
            print(f.read())
            qprompt.ask_str("Scan qr and press ENTER")
            success, info = LoginControl().login_result(res["result"]["qrcode"], "HA_3y9q4ak7g4ephrvke",
                                                        configJson["config"]["clientId"])
            configJson["token"] = info
            with open('config.json', 'w', encoding='utf-8') as f:
                json.dump(configJson, f, ensure_ascii=False, indent=4)
            config = info
        else:
            config = configJson['token']
else:
    configJson = {}
    configJson["config"] = {}
    sel = qprompt.ask_str("Please enter userCode and press ENTER")
    configJson["config"]["clientId"] = sel

    sel = qprompt.ask_str("Please enter MQTT server and press ENTER", dft="localhost")
    configJson["config"]["mqttServer"] = sel

    sel = qprompt.ask_str("Please enter MQTT port and press ENTER", dft="1883")
    configJson["config"]["mqttPort"] = sel

    sel = qprompt.ask_str("Please enter MQTT Username and press ENTER", dft="")
    configJson["config"]["mqttUsername"] = sel

    sel = qprompt.ask_str("Please enter MQTT Password and press ENTER", dft="")

    configJson["config"]["mqttPassword"] = sel
    configJson["config"]["mqttTopic"] = "tuya2mqtt"
    configJson["config"]["enableHomeassistant"] = True
    configJson["config"]["homeassistantTopic"] = "homeassistant"

    res = LoginControl().qr_code("HA_3y9q4ak7g4ephrvke", "haauthorize", configJson["config"]["clientId"])
    print(res["result"]["qrcode"])
    qr = qrcode.QRCode()
    qr.add_data(f"tuyaSmart--qrLogin?token={res["result"]["qrcode"]}")
    f = io.StringIO()
    qr.print_ascii(out=f)
    f.seek(0)
    print(f.read())
    qprompt.ask_str("Scan qr and press ENTER")
    success, info = LoginControl().login_result(res["result"]["qrcode"], "HA_3y9q4ak7g4ephrvke", configJson["config"]["clientId"])
    configJson["token"] = info
    with open('config.json', 'w', encoding='utf-8') as f:
        json.dump(configJson, f, ensure_ascii=False, indent=4)
    config = info

token_listener = TokenListener()
manager = ManagerCompat(
    "HA_3y9q4ak7g4ephrvke",
    configJson["config"]["clientId"],
    config["terminal_id"],
    config["endpoint"],
    config,
    token_listener,
)
refresh_token_thread = threading.Thread(target=refresh_token, args=({manager}))
listener = DeviceListener(manager)
manager.add_device_listener(listener)
manager.update_device_cache()
manager.refresh_mq()
sleep(1)
local_mqtt_client = local_mqtt_connect()
local_mqtt_client.loop_start()

for device_map in manager.device_map.values():
    print(f"trying to subscribe to device {device_map.id}\n")
    manager.mq.subscribe_device(device_map.id, device_map)
    subscribe_message(local_mqtt_client, device_map)
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/device_id",
                    f"{device_map.id}")
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/local_key",
                    f"{device_map.local_key}")
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/product_id",
                    f"{device_map.product_id}")
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/product_name",
                    f"{device_map.product_name}")
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/online",
                    f"{device_map.online}")
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/support_local",
                    f"{device_map.support_local}")
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/icon",
                    f"https://images.tuyacn.com/{device_map.icon}")
    publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/raw",
                    f"{device_map}")
    for k, v in manager.device_map[device_map.id].status.items():
        # print(f"\t{k}: {v}")
        publish_message(local_mqtt_client,
                        f"{configJson["config"]["mqttTopic"]}/{device_map.owner_id}/devices/{device_map.id}/status/{k}", f"{v}")
print("Tuya2mqtt started")
publish_message(local_mqtt_client,
                    f"{configJson["config"]["mqttTopic"]}/status",
                    f"Online")
refresh_token_thread.start()
