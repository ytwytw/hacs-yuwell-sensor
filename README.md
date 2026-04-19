# Yuwell Anytime CT5

Yuwell Anytime CT5 is a HACS-installable Home Assistant integration for compatible `Anytime*` CGM sensors.

It connects locally over Bluetooth and adds the sensor to Home Assistant.

## Requirements

- Home Assistant with Bluetooth support
- A local Bluetooth adapter or Bluetooth proxy
- A compatible `Anytime*` sensor

## Install With HACS

1. Open HACS in Home Assistant.
2. Open the menu in the top-right corner and choose `Custom repositories`.
3. Add this repository URL.
4. Select repository type `Integration`.
5. Find `Yuwell Anytime CT5` in HACS and install it.
6. Restart Home Assistant if HACS asks you to.

## Configure

1. In Home Assistant, go to `Settings -> Devices & Services`.
2. Select `Add Integration`.
3. Search for `Yuwell Anytime`.
4. Choose the discovered `Anytime*` device.
5. Finish the setup flow.

After setup, the integration creates the sensor entities in Home Assistant and keeps them updated automatically.
