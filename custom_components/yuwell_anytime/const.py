from homeassistant.const import Platform

DOMAIN = "yuwell_anytime"
CONF_PROBE_VERIFIED = "probe_verified"
CONF_RETIRED = "retired"
CONF_ACTIVATION_MODE = "activation_mode"
CONF_SENSOR_CODE = "sensor_code"
CONF_RAW_UDI = "raw_udi"
CONF_LOT = "lot"
CONF_PRODUCTION_DATE = "production_date"
CONF_EXPIRY_DATE = "expiry_date"
CONF_AUTH_K = "auth_k"
CONF_AUTH_R = "auth_r"
CONF_DEVICE_COMMUNICATE_ID = "device_communicate_id"

MANUFACTURER = "Yuwell"
MODEL = "Anytime CT5"
LOCAL_NAME_PREFIX = "Anytime"

SERVICE_UUID = "00001000-1212-efde-1523-785feabcd123"
NOTIFY_CHARACTERISTIC_UUID = "00001001-1212-efde-1523-785feabcd123"
WRITE_CHARACTERISTIC_UUID = "00001002-1212-efde-1523-785feabcd123"

PLATFORMS: list[Platform] = [Platform.SENSOR, Platform.BUTTON]

SERVICE_DEBUG_BACKFILL_PROBE = "debug_backfill_probe"
SERVICE_SET_ACTIVATION_CONTEXT = "set_activation_context"
SERVICE_RETRY_ACTIVATION = "retry_activation"
SERVICE_RESET_ARCHIVE_COUNTERS = "reset_archive_counters"
SERVICE_REPAIR_RECORDER_HISTORY = "repair_recorder_history"
SERVICE_SET_SENSOR_RETIRED = "set_sensor_retired"
