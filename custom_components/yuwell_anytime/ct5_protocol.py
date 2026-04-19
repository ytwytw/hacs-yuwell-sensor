from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Iterable

SERVICE_UUID = "00001000-1212-efde-1523-785feabcd123"
NOTIFY_CHARACTERISTIC_UUID = "00001001-1212-efde-1523-785feabcd123"
WRITE_CHARACTERISTIC_UUID = "00001002-1212-efde-1523-785feabcd123"

TRANSMITTER_VERSION_OPCODE = 0x01
CHECK_OPCODE = 0x05
UNBIND_OPCODE = 0x0A
CHECK_ID_OPCODE = 0x31
SET_DATE_OPCODE = 0x03
INIT_OPCODE = 0x06
PULL_GLUCOSE_OPCODE = 0x36
FAST_PULL_OPCODE = 0x37
RESET_CHECK_OPCODE = 0x11
LOW_POWER_OPCODE = 0x0F
PUSH_OPCODE = 0x35
SET_ID_OPCODE = 0x30
SET_PARAMETERS_OPCODE = 0x38
QUERY_SSN_OPCODE = 0x3F

DEFAULT_CHECK_ID_DIGITS = (0x00, 0x08, 0x08, 0x00)

_TREND_NAMES = {
    0: "none",
    1: "drop_fast_low",
    2: "drop_fast",
    3: "drop_slow",
    4: "steady",
    5: "rise_slow",
    6: "rise_fast",
    7: "none_bgi",
}

_STATUS_NAMES = {
    0: "none",
    1: "data_error",
    2: "algorithm_error",
    4: "init_complete",
    5: "session_complete",
    11: "noise",
    12: "sensitivity_attenuation",
    13: "take_off",
    14: "breakage",
    15: "touch",
    16: "flooding_water",
    102: "current_large",
    103: "current_small",
    105: "recovery",
}

_CALIBRATION_STATUS_NAMES = {
    0: "not_available",
    1: "calibration_available",
    2: "calibration_hope",
    3: "calibration_init",
    4: "calibration_required",
}

_KNOWN_STATUS_CODES = frozenset(_STATUS_NAMES)
_KNOWN_PUSH_FRAME_LENGTHS = {15, 19}
_FAST_PULL_RECORD_SIZES = (11, 15)


@dataclass(frozen=True)
class DecodedGlucose:
    glucose_id: int
    glucose_mg: int
    glucose_mmol: float
    trend: str
    trend_code: int
    temperature_c: float
    ib: float
    iw: float
    status_code: int
    error_code: str
    calibration_status: str
    variant: str
    cipher: int
    be_voltage_mv: int | None = None
    we_voltage_mv: int | None = None
    re_voltage_mv: int | None = None
    ce_voltage_mv: int | None = None
    battery_mv: int | None = None

    def summary(self) -> str:
        base = (
            f"id={self.glucose_id} glucose={self.glucose_mg}mg/dL "
            f"({self.glucose_mmol:.1f}mmol/L) trend={self.trend} "
            f"temp={self.temperature_c:.2f}C iw={self.iw:.2f} ib={self.ib:.2f} "
            f"status={self.status_code}:{self.error_code} "
            f"calibration={self.calibration_status} cipher={self.cipher}"
        )
        if self.variant == "ct5_voltage":
            base = (
                f"{base} voltages={self.be_voltage_mv}/{self.we_voltage_mv}/"
                f"{self.re_voltage_mv}/{self.ce_voltage_mv}mV "
                f"battery={self.battery_mv}mV"
            )
        return base


@dataclass(frozen=True)
class ParsedTransmitterVersion:
    year: int
    month: int
    day: int
    protocol_code: str | None
    version: str | None
    algorithm_version: str | None


@dataclass(frozen=True)
class ParsedCheckResponse:
    result_code: int
    field_a: float
    field_b: float
    field_c: float


@dataclass(frozen=True)
class ParsedResetCheck:
    is_bound: bool
    unbind_type: int
    transmitter_tips: int
    length_response: int


@dataclass(frozen=True)
class ParsedSetIdResponse:
    success: bool
    cipher: int | None = None


@dataclass(frozen=True)
class ParsedQuerySsnResponse:
    decrypted_bytes: bytes
    decrypted_text: str


@dataclass(frozen=True)
class ParsedSetupParameters:
    success: bool
    k: float
    r: float
    interval_t: int
    cycle: int
    switch_magnetic_state: int
    diabetic_type: int
    echoed_id: str | None = None
    raw_plaintext: bytes = b""


@dataclass(frozen=True)
class ParsedAdvertisementVerify:
    type_code: int | None = None
    category: str | None = None
    name: str | None = None
    bound: bool | None = None
    manufacturer_format: int | None = None
    manufacturer_record_count: int | None = None
    manufacturer_start_index: int | None = None
    manufacturer_encrypted_payload: bytes | None = None
    manufacturer_checksum: int | None = None


@dataclass(frozen=True)
class ParsedMessage:
    opcode: int
    kind: str
    raw: bytes
    checksum_valid: bool
    protocol_valid: bool = False
    glucose_id: int | None = None
    glucose: DecodedGlucose | None = None
    glucose_records: tuple[DecodedGlucose, ...] = ()
    candidate_ciphers: tuple[int, ...] = ()
    transmitter_version: ParsedTransmitterVersion | None = None
    check_response: ParsedCheckResponse | None = None
    reset_check: ParsedResetCheck | None = None
    set_id_response: ParsedSetIdResponse | None = None
    query_ssn_response: ParsedQuerySsnResponse | None = None
    setup_parameters: ParsedSetupParameters | None = None
    unbind_success: bool | None = None

    def summary(self) -> str:
        prefix = f"{self.kind} ({self.opcode:#04x})"
        if len(self.glucose_records) > 1 and self.glucose is not None:
            prefix = (
                f"{prefix}, glucose_count={len(self.glucose_records)} "
                f"last={self.glucose.summary()}"
            )
        elif self.glucose is not None:
            prefix = f"{prefix}, {self.glucose.summary()}"
        elif self.glucose_id is not None:
            prefix = f"{prefix}, glucose_id={self.glucose_id}"
        elif self.transmitter_version is not None:
            prefix = (
                f"{prefix}, version={self.transmitter_version.version} "
                f"alg={self.transmitter_version.algorithm_version} "
                f"date={self.transmitter_version.year:04d}-"
                f"{self.transmitter_version.month:02d}-"
                f"{self.transmitter_version.day:02d}"
            )
        elif self.set_id_response is not None:
            prefix = (
                f"{prefix}, success={self.set_id_response.success} "
                f"cipher={self.set_id_response.cipher}"
            )
        elif self.query_ssn_response is not None:
            prefix = (
                f"{prefix}, decrypted_len={len(self.query_ssn_response.decrypted_bytes)} "
                f"text={self.query_ssn_response.decrypted_text!r}"
            )
        elif self.setup_parameters is not None:
            prefix = (
                f"{prefix}, k={self.setup_parameters.k} r={self.setup_parameters.r} "
                f"interval={self.setup_parameters.interval_t} cycle={self.setup_parameters.cycle}"
            )
        elif self.reset_check is not None:
            prefix = (
                f"{prefix}, bound={self.reset_check.is_bound} "
                f"unbind_type={self.reset_check.unbind_type} "
                f"tips={self.reset_check.transmitter_tips}"
            )
        elif self.check_response is not None:
            prefix = (
                f"{prefix}, result={self.check_response.result_code} "
                f"field_a={self.check_response.field_a:.2f} "
                f"field_b={self.check_response.field_b:.2f} "
                f"field_c={self.check_response.field_c:.2f}"
            )
        elif self.unbind_success is not None:
            prefix = f"{prefix}, success={self.unbind_success}"
        if self.candidate_ciphers:
            prefix = f"{prefix}, candidate_ciphers={self.candidate_ciphers}"
        if self.protocol_valid == self.checksum_valid:
            status = "checksum=ok" if self.checksum_valid else "checksum=bad"
        else:
            status = (
                f"checksum={'ok' if self.checksum_valid else 'bad'} "
                f"protocol={'ok' if self.protocol_valid else 'bad'}"
            )
        return f"{prefix}, {status}, raw={format_hex(self.raw)}"


def format_hex(data: bytes) -> str:
    return "-".join(f"{byte:02X}" for byte in data)


def checksum(payload: bytes) -> int:
    return sum(payload) & 0xFF


def append_checksum(payload: bytes) -> bytes:
    return payload + bytes([checksum(payload)])


def verify_checksum(frame: bytes) -> bool:
    return len(frame) > 1 and checksum(frame[:-1]) == frame[-1]


def _normalize_check_id_digits(check_id_digits: Iterable[int]) -> tuple[int, int, int, int]:
    digits = tuple(check_id_digits)
    if len(digits) != 4:
        raise ValueError("check_id_digits must contain exactly four values")
    if any(not 0 <= value <= 0xFF for value in digits):
        raise ValueError("check_id_digits values must fit in a single byte")
    return digits  # type: ignore[return-value]


def build_check_id_request(check_id_digits: Iterable[int] = DEFAULT_CHECK_ID_DIGITS) -> bytes:
    digits = _normalize_check_id_digits(check_id_digits)
    return append_checksum(bytes([CHECK_ID_OPCODE, *digits]))


def build_set_date_request(moment: datetime | None = None) -> bytes:
    if moment is None:
        moment = datetime.now().astimezone()
    elif moment.tzinfo is not None:
        moment = moment.astimezone()

    year = moment.year - 1900
    if not 0 <= year <= 0xFF:
        raise ValueError(f"year {moment.year} is out of supported range")

    payload = bytes(
        [
            SET_DATE_OPCODE,
            year,
            moment.month,
            moment.day,
            moment.hour,
            moment.minute,
            moment.second,
        ]
    )
    return append_checksum(payload)


def build_fast_pull_request(next_glucose_id: int, *, count: int = 1) -> bytes:
    if not 0 <= next_glucose_id <= 0xFFFF:
        raise ValueError("next_glucose_id must fit in uint16")
    if not 1 <= count <= 0xFF:
        raise ValueError("count must fit in uint8 and be at least 1")

    payload = bytes(
        [
            FAST_PULL_OPCODE,
            next_glucose_id & 0xFF,
            (next_glucose_id >> 8) & 0xFF,
            count,
        ]
    )
    return append_checksum(payload)


def build_check_device_reset_request() -> bytes:
    return append_checksum(bytes([RESET_CHECK_OPCODE, 0x55, 0xAA]))


def build_low_power_request() -> bytes:
    return append_checksum(bytes([LOW_POWER_OPCODE, 0x55, 0xAA]))


def build_push_ack() -> bytes:
    return append_checksum(bytes([PUSH_OPCODE, 0x55, 0xAA]))


def build_transmitter_version_request() -> bytes:
    return bytes([TRANSMITTER_VERSION_OPCODE])


def build_check_request() -> bytes:
    return append_checksum(bytes([CHECK_OPCODE, 0x55, 0xAA]))


def build_init_request() -> bytes:
    return append_checksum(bytes([INIT_OPCODE, 0x55, 0xAA]))


def _normalize_octets(values: Iterable[int], *, count: int, label: str) -> tuple[int, ...]:
    octets = tuple(values)
    if len(octets) != count:
        raise ValueError(f"{label} must contain exactly {count} values")
    if any(not 0 <= value <= 0xFF for value in octets):
        raise ValueError(f"{label} values must fit in a single byte")
    return octets


def _normalize_auth_id(auth_id: str) -> bytes:
    encoded = auth_id.encode("ascii")
    if len(encoded) != 4:
        raise ValueError("auth_id must be exactly 4 ASCII characters")
    return encoded


def _convolve(lhs: Iterable[int], rhs: Iterable[int]) -> tuple[int, ...]:
    left = tuple(lhs)
    right = tuple(rhs)
    output = [0] * len(left)
    for left_index in range(len(left)):
        for right_index in range(len(right)):
            output_index = left_index - right_index
            if output_index >= 0:
                output[left_index] += left[right_index] * right[output_index]
    return tuple(output)


def _decimal_fraction_byte(value: float, *, scale: int) -> tuple[int, int]:
    precision = Decimal("1").scaleb(-scale)
    rounded = Decimal(str(value)).quantize(precision, rounding=ROUND_HALF_UP)
    integer = int(rounded)
    fraction = int((rounded - Decimal(integer)) * Decimal(100))
    return integer & 0xFF, fraction & 0xFF


def build_set_id_request(random_a: Iterable[int], random_b: Iterable[int]) -> bytes:
    normalized_a = _normalize_octets(random_a, count=4, label="random_a")
    normalized_b = _normalize_octets(random_b, count=4, label="random_b")
    convolved = _convolve(normalized_b, normalized_a)
    payload = bytes(
        [
            SET_ID_OPCODE,
            *normalized_b,
            *(value & 0xFF for value in convolved),
        ]
    )
    return append_checksum(payload)


def build_query_ssn_request() -> bytes:
    return append_checksum(bytes([QUERY_SSN_OPCODE, 0x55, 0xAA]))


def build_set_parameters_request(
    k: float,
    r: float,
    cipher: int,
    auth_id: str,
    *,
    interval_t: int = 3,
    cycle: int = 16,
    switch_magnetic_state: int = 0x55,
    diabetic_type: int = 0,
) -> bytes:
    if not 0 <= interval_t <= 0xFF:
        raise ValueError("interval_t must fit in uint8")
    if not 0 <= cycle <= 0xFF:
        raise ValueError("cycle must fit in uint8")
    if not 0 <= switch_magnetic_state <= 0xFF:
        raise ValueError("switch_magnetic_state must fit in uint8")
    if not 0 <= diabetic_type <= 0xFF:
        raise ValueError("diabetic_type must fit in uint8")

    auth_bytes = _normalize_auth_id(auth_id)
    k_int, k_frac = _decimal_fraction_byte(k, scale=2)
    r_int, r_frac = _decimal_fraction_byte(r, scale=1)
    plain_payload = bytes(
        [
            k_int,
            k_frac,
            r_int,
            r_frac,
            interval_t,
            cycle,
            switch_magnetic_state,
            diabetic_type,
            *auth_bytes,
        ]
    )
    encrypted_payload = encode_ct5_cipher(plain_payload, cipher)
    return append_checksum(bytes([SET_PARAMETERS_OPCODE]) + encrypted_payload)


def build_unbind_request(auth_id: str) -> bytes:
    return append_checksum(bytes([UNBIND_OPCODE]) + _normalize_auth_id(auth_id))


def build_pull_glucose_request(glucose_id: int) -> bytes:
    if not 0 <= glucose_id <= 0xFFFF:
        raise ValueError("glucose_id must fit in uint16")
    return append_checksum(
        bytes(
            [
                0x55,
                (glucose_id >> 8) & 0xFF,
                glucose_id & 0xFF,
            ]
        )
    )


def apply_ct5_cipher(data: bytes, cipher: int) -> bytes:
    if not 0 <= cipher <= 0xFF:
        raise ValueError("cipher must fit in uint8")
    if not data:
        return b""

    bits = "".join(f"{(byte ^ cipher) & 0xFF:08b}" for byte in data)
    mutable_bits = list(bits)
    for index in range(len(mutable_bits) - 1):
        if mutable_bits[index + 1] == "0":
            mutable_bits[index] = "1" if mutable_bits[index] == "0" else "0"

    return bytes(
        int("".join(mutable_bits[index : index + 8]), 2)
        for index in range(0, len(mutable_bits), 8)
    )


def encode_ct5_cipher(data: bytes, cipher: int) -> bytes:
    if not 0 <= cipher <= 0xFF:
        raise ValueError("cipher must fit in uint8")
    if not data:
        return b""

    output_bits = "".join(f"{byte:08b}" for byte in data)
    input_bits = ["0"] * len(output_bits)
    input_bits[-1] = output_bits[-1]
    for index in range(len(output_bits) - 2, -1, -1):
        if input_bits[index + 1] == "0":
            input_bits[index] = "1" if output_bits[index] == "0" else "0"
        else:
            input_bits[index] = output_bits[index]

    return bytes(
        int("".join(input_bits[index : index + 8]), 2) ^ cipher
        for index in range(0, len(input_bits), 8)
    )


def parse_transmitter_version_response(frame: bytes) -> ParsedTransmitterVersion | None:
    if not frame or frame[0] != TRANSMITTER_VERSION_OPCODE or len(frame) != 14:
        return None
    protocol_code_bytes = bytes([frame[5]])
    protocol_code = protocol_code_bytes.decode("ascii", errors="ignore") or None
    version = "V" + "".join(str(byte) for byte in frame[6:10])
    algorithm_version = "V" + "".join(str(byte) for byte in frame[10:14])
    return ParsedTransmitterVersion(
        year=(frame[1] * 100) + frame[2],
        month=frame[3],
        day=frame[4],
        protocol_code=protocol_code,
        version=version,
        algorithm_version=algorithm_version,
    )


def parse_check_response(
    frame: bytes,
    *,
    threshold: float = 0.0,
) -> ParsedCheckResponse | None:
    if not verify_checksum(frame) or len(frame) != 20 or frame[0] != CHECK_OPCODE:
        return None
    field_a = int.from_bytes(frame[2:4], byteorder="big") / 100.0
    field_b = int.from_bytes(frame[5:7], byteorder="big") / 100.0
    field_c = frame[8] / 100.0
    result_code = 3 if field_b < threshold else 0
    return ParsedCheckResponse(
        result_code=result_code,
        field_a=field_a,
        field_b=field_b,
        field_c=field_c,
    )


def parse_reset_check_response(frame: bytes) -> ParsedResetCheck | None:
    if not verify_checksum(frame) or len(frame) < 14 or frame[0] != RESET_CHECK_OPCODE:
        return None
    if frame[2] not in {0, 1}:
        return None
    is_bound = frame[2] == 1
    transmitter_tips = frame[12]
    unbind_type = -1
    if not is_bound and transmitter_tips == 0x22:
        if frame[8] == 0:
            unbind_type = 0
        elif frame[8] == 1:
            unbind_type = 1
        else:
            return None
    return ParsedResetCheck(
        is_bound=is_bound,
        unbind_type=unbind_type,
        transmitter_tips=transmitter_tips,
        length_response=len(frame),
    )


def parse_set_id_response(
    frame: bytes,
    random_a: Iterable[int],
) -> ParsedSetIdResponse | None:
    if not verify_checksum(frame) or not frame or frame[0] != SET_ID_OPCODE:
        return None
    normalized_a = _normalize_octets(random_a, count=4, label="random_a")
    if len(frame) <= 6:
        return None
    convolved = _convolve(tuple(frame[5:-1]), normalized_a)
    if not convolved:
        return ParsedSetIdResponse(success=False, cipher=None)
    folded = convolved[0]
    for value in convolved[1:]:
        folded ^= value
    return ParsedSetIdResponse(success=True, cipher=folded & 0xFF)


def parse_query_ssn_response(frame: bytes, cipher: int) -> ParsedQuerySsnResponse | None:
    if not frame or frame[0] != QUERY_SSN_OPCODE or len(frame) <= 1:
        return None
    decrypted = apply_ct5_cipher(frame[1:], cipher)
    return ParsedQuerySsnResponse(
        decrypted_bytes=decrypted,
        decrypted_text=decrypted.decode("latin-1"),
    )


def parse_set_parameters_response(frame: bytes, cipher: int) -> ParsedSetupParameters | None:
    if not verify_checksum(frame) or len(frame) != 14 or frame[0] != SET_PARAMETERS_OPCODE:
        return None
    plain = apply_ct5_cipher(frame[1:-1], cipher)
    if len(plain) != 12:
        return None
    echoed_id = plain[8:12].decode("ascii", errors="ignore") or None
    return ParsedSetupParameters(
        success=True,
        k=plain[0] + (plain[1] / 100.0),
        r=plain[2] + (plain[3] / 100.0),
        interval_t=plain[4],
        cycle=plain[5],
        switch_magnetic_state=plain[6],
        diabetic_type=plain[7],
        echoed_id=echoed_id,
        raw_plaintext=plain,
    )


def parse_unbind_response(frame: bytes) -> bool:
    return bool(frame) and frame[0] == UNBIND_OPCODE and verify_checksum(frame)


def parse_advertisement_verify(payload: bytes) -> ParsedAdvertisementVerify | None:
    if not payload:
        return None

    parsed = ParsedAdvertisementVerify()
    offset = 0
    while offset + 1 < len(payload):
        length = payload[offset]
        offset += 1
        if length <= 1:
            break
        if offset + length > len(payload) + 1:
            break
        field_type = payload[offset]
        offset += 1
        field_data = payload[offset : offset + length - 1]
        offset += length - 1

        if field_type == 0x01 and length == 2:
            parsed = ParsedAdvertisementVerify(
                **{**parsed.__dict__, "type_code": field_data[0]}
            )
            continue

        if field_type == 0xFF and length in {5, 27}:
            category = field_data[:3].decode("ascii", errors="ignore") or None
            bound = field_data[3] == 1
            updates: dict[str, object] = {
                "category": category,
                "bound": bound,
            }
            if length == 27 and len(field_data) >= 26:
                descriptor = field_data[4]
                updates.update(
                    {
                        "manufacturer_format": (descriptor >> 4) & 0x0F,
                        "manufacturer_record_count": descriptor & 0x0F,
                        "manufacturer_start_index": int.from_bytes(
                            field_data[5:7],
                            byteorder="little",
                        ),
                        "manufacturer_encrypted_payload": field_data[7:25],
                        "manufacturer_checksum": field_data[25],
                    }
                )
            parsed = ParsedAdvertisementVerify(**{**parsed.__dict__, **updates})
            continue

        if field_type == 0x09:
            decoded = field_data.decode("ascii", errors="ignore").rstrip("\x00") or None
            if length in {11, 13, 18}:
                parsed = ParsedAdvertisementVerify(**{**parsed.__dict__, "name": decoded})
            elif length == 8:
                parsed = ParsedAdvertisementVerify(
                    **{**parsed.__dict__, "category": decoded}
                )

    if (
        parsed.type_code is None
        and parsed.category is None
        and parsed.name is None
        and parsed.bound is None
    ):
        return None
    return parsed


def _decode_error_code(status_code: int) -> str:
    return _STATUS_NAMES.get(status_code, "unknown")


def _decode_calibration_status(status_code: int, trend_code: int, glucose_mg: int) -> int:
    if status_code == 0 and glucose_mg > 0 and trend_code in {3, 4, 5}:
        return 1
    return 0


def _rebuild_ct5_frame(frame: bytes, cipher: int) -> bytes:
    if len(frame) not in _KNOWN_PUSH_FRAME_LENGTHS:
        raise ValueError(f"unsupported CT5 frame length {len(frame)}")
    if not verify_checksum(frame):
        raise ValueError("CT5 frame checksum is invalid")

    decoded_payload = apply_ct5_cipher(frame[3:-1], cipher)
    rebuilt = frame[:3] + decoded_payload
    return append_checksum(rebuilt)


def _decode_rebuilt_ct5_glucose(rebuilt: bytes, cipher: int) -> DecodedGlucose:
    variant = "ct5_voltage" if len(rebuilt) == 19 else "ct5"

    glucose_id = rebuilt[1] | (rebuilt[2] << 8)
    ib = int.from_bytes(rebuilt[3:5], byteorder="big") / 100.0
    iw = int.from_bytes(rebuilt[5:7], byteorder="big") / 100.0
    temperature_c = (rebuilt[7] - 40) + (rebuilt[8] / 100.0)
    packed_trend_and_glucose = rebuilt[9]
    trend_code = (packed_trend_and_glucose >> 4) & 0x0F
    glucose_mg = ((packed_trend_and_glucose & 0x0F) << 8) | rebuilt[10]
    status_code = rebuilt[11]
    calibration_status_code = _decode_calibration_status(status_code, trend_code, glucose_mg)

    be_voltage_mv = we_voltage_mv = re_voltage_mv = ce_voltage_mv = battery_mv = None
    if len(rebuilt) == 19:
        be_voltage_mv = rebuilt[12] * 6
        we_voltage_mv = rebuilt[13] * 6
        re_voltage_mv = rebuilt[14] * 6
        ce_voltage_mv = rebuilt[15] * 6
        battery_mv = (rebuilt[16] << 8) | rebuilt[17]

    return DecodedGlucose(
        glucose_id=glucose_id,
        glucose_mg=glucose_mg,
        glucose_mmol=round(glucose_mg / 18.0, 1),
        trend=_TREND_NAMES.get(trend_code, "unknown"),
        trend_code=trend_code,
        temperature_c=round(temperature_c, 2),
        ib=round(ib, 2),
        iw=round(iw, 2),
        status_code=status_code,
        error_code=_decode_error_code(status_code),
        calibration_status=_CALIBRATION_STATUS_NAMES[calibration_status_code],
        variant=variant,
        cipher=cipher,
        be_voltage_mv=be_voltage_mv,
        we_voltage_mv=we_voltage_mv,
        re_voltage_mv=re_voltage_mv,
        ce_voltage_mv=ce_voltage_mv,
        battery_mv=battery_mv,
    )


def decode_ct5_current_glucose(frame: bytes, cipher: int) -> DecodedGlucose:
    rebuilt = _rebuild_ct5_frame(frame, cipher)
    return _decode_rebuilt_ct5_glucose(rebuilt, cipher)


def decode_ct5_pull_glucose(frame: bytes, cipher: int) -> DecodedGlucose:
    if not frame or frame[0] != PULL_GLUCOSE_OPCODE:
        raise ValueError("frame is not a CT5 single-pull response")
    rebuilt = _rebuild_ct5_frame(frame, cipher)
    return _decode_rebuilt_ct5_glucose(rebuilt, cipher)


def _looks_like_ct5_glucose(decoded: DecodedGlucose) -> bool:
    if decoded.glucose_mg <= 0 or decoded.glucose_mg > 500:
        return False
    if decoded.trend_code not in _TREND_NAMES:
        return False
    if not (0.0 <= decoded.ib <= 50.0 and 0.0 <= decoded.iw <= 50.0):
        return False
    if not (20.0 <= decoded.temperature_c <= 45.0):
        return False
    if decoded.status_code not in _KNOWN_STATUS_CODES and decoded.status_code != 0:
        return False
    if decoded.variant == "ct5_voltage":
        voltages = [
            decoded.be_voltage_mv,
            decoded.we_voltage_mv,
            decoded.re_voltage_mv,
            decoded.ce_voltage_mv,
            decoded.battery_mv,
        ]
        if any(value is None for value in voltages):
            return False
        if any(value <= 0 for value in voltages if value is not None):
            return False
    return True


def _try_decode_ct5_glucose(frame: bytes, cipher: int) -> DecodedGlucose | None:
    try:
        decoded = decode_ct5_current_glucose(frame, cipher)
    except ValueError:
        return None
    if not _looks_like_ct5_glucose(decoded):
        return None
    return decoded


def _decode_fast_pull_records_with_record_size(
    frame: bytes,
    cipher: int,
    record_size: int,
) -> tuple[DecodedGlucose, ...]:
    if not verify_checksum(frame):
        raise ValueError("CT5 frame checksum is invalid")
    payload = frame[3:-1]
    cleaned_chunks: list[bytes] = []
    for offset in range(0, len(payload), record_size):
        chunk = payload[offset : offset + record_size]
        if len(chunk) != record_size:
            break
        if all(byte == 0xFC for byte in chunk) or all(byte == 0xFF for byte in chunk):
            break
        cleaned_chunks.append(chunk)
    if not cleaned_chunks:
        return ()

    plain_payload = apply_ct5_cipher(b"".join(cleaned_chunks), cipher)
    glucose_id = int.from_bytes(frame[1:3], byteorder="little")
    records: list[DecodedGlucose] = []
    for index in range(0, len(plain_payload), record_size):
        rebuilt = append_checksum(
            bytes(
                [
                    FAST_PULL_OPCODE,
                    glucose_id & 0xFF,
                    (glucose_id >> 8) & 0xFF,
                ]
            )
            + plain_payload[index : index + record_size]
        )
        decoded = _decode_rebuilt_ct5_glucose(rebuilt, cipher)
        if not _looks_like_ct5_glucose(decoded):
            break
        records.append(decoded)
        glucose_id += 1
    return tuple(records)


def decode_ct5_fast_pull_series(frame: bytes, cipher: int) -> tuple[DecodedGlucose, ...]:
    if not frame or frame[0] != FAST_PULL_OPCODE:
        raise ValueError("frame is not a CT5 fast-pull response")
    if not verify_checksum(frame):
        raise ValueError("CT5 frame checksum is invalid")
    if len(frame) == 4:
        return ()

    payload_length = len(frame) - 4
    candidate_sizes = [
        record_size
        for record_size in _FAST_PULL_RECORD_SIZES
        if payload_length % record_size == 0
    ]
    if not candidate_sizes:
        raise ValueError(f"unsupported CT5 fast-pull frame length {len(frame)}")

    best_records: tuple[DecodedGlucose, ...] = ()
    best_score = (-1, -1, -1)
    for record_size in candidate_sizes:
        records = _decode_fast_pull_records_with_record_size(frame, cipher, record_size)
        score = (
            len(records),
            records[-1].glucose_id if records else -1,
            record_size,
        )
        if score > best_score:
            best_records = records
            best_score = score
    return best_records


def infer_ct5_cipher_candidates(frame: bytes) -> tuple[int, ...]:
    if not verify_checksum(frame):
        return ()

    candidates: list[int] = []
    seen_signatures: set[tuple[object, ...]] = set()
    for cipher in range(0x100):
        if frame[0] == FAST_PULL_OPCODE:
            try:
                records = decode_ct5_fast_pull_series(frame, cipher)
            except ValueError:
                continue
            if not records:
                continue
            signature = tuple(
                (
                    decoded.glucose_id,
                    decoded.glucose_mg,
                    decoded.trend,
                    decoded.status_code,
                    decoded.temperature_c,
                    decoded.iw,
                    decoded.ib,
                    decoded.be_voltage_mv,
                    decoded.we_voltage_mv,
                    decoded.re_voltage_mv,
                    decoded.ce_voltage_mv,
                    decoded.battery_mv,
                )
                for decoded in records
            )
        else:
            if len(frame) not in _KNOWN_PUSH_FRAME_LENGTHS:
                continue
            try:
                decoded = decode_ct5_current_glucose(frame, cipher)
            except ValueError:
                continue
            if not _looks_like_ct5_glucose(decoded):
                continue

            signature = (
                decoded.glucose_id,
                decoded.glucose_mg,
                decoded.trend,
                decoded.status_code,
                decoded.temperature_c,
                decoded.iw,
                decoded.ib,
                decoded.be_voltage_mv,
                decoded.we_voltage_mv,
                decoded.re_voltage_mv,
                decoded.ce_voltage_mv,
                decoded.battery_mv,
            )
        if signature in seen_signatures:
            candidates.append(cipher)
            continue

        seen_signatures.add(signature)
        candidates.append(cipher)

    return tuple(candidates)


def _kind_for_opcode(opcode: int, raw: bytes) -> str:
    if opcode == TRANSMITTER_VERSION_OPCODE:
        return "transmitter_version"
    if opcode == CHECK_OPCODE:
        return "check"
    if opcode == UNBIND_OPCODE:
        return "unbind"
    if opcode == SET_ID_OPCODE:
        return "set_id"
    if opcode == CHECK_ID_OPCODE:
        return "check_id"
    if opcode == SET_DATE_OPCODE:
        return "set_date"
    if opcode == INIT_OPCODE:
        return "init"
    if opcode == PULL_GLUCOSE_OPCODE:
        return "pull_glucose"
    if opcode == FAST_PULL_OPCODE:
        return "fast_pull"
    if opcode == SET_PARAMETERS_OPCODE:
        return "set_parameters"
    if opcode == QUERY_SSN_OPCODE:
        return "query_ssn"
    if opcode == RESET_CHECK_OPCODE:
        return "reset_check"
    if opcode == LOW_POWER_OPCODE:
        return "low_power"
    if opcode == PUSH_OPCODE and raw[1:3] == b"\x55\xaa":
        return "push_ack"
    if opcode == PUSH_OPCODE:
        return "push_data"
    return "unknown"


def parse_message(
    frame: bytes,
    *,
    cipher: int | None = None,
    auto_infer_cipher: bool = True,
    random_a: Iterable[int] | None = None,
    check_threshold: float = 0.0,
) -> ParsedMessage:
    if not frame:
        raise ValueError("cannot parse an empty frame")

    opcode = frame[0]
    kind = _kind_for_opcode(opcode, frame)
    glucose_id = None
    checksum_valid = verify_checksum(frame)
    protocol_valid = checksum_valid

    candidate_ciphers: tuple[int, ...] = ()
    glucose = None
    glucose_records: tuple[DecodedGlucose, ...] = ()
    transmitter_version = None
    check_response = None
    reset_check = None
    set_id_response = None
    query_ssn_response = None
    setup_parameters = None
    unbind_success = None

    if kind == "transmitter_version":
        transmitter_version = parse_transmitter_version_response(frame)
        protocol_valid = transmitter_version is not None
    elif kind == "check":
        check_response = parse_check_response(frame, threshold=check_threshold)
        protocol_valid = check_response is not None
    elif kind == "set_id":
        if random_a is not None:
            set_id_response = parse_set_id_response(frame, random_a)
            protocol_valid = set_id_response is not None
    elif kind == "query_ssn":
        if cipher is not None:
            query_ssn_response = parse_query_ssn_response(frame, cipher)
            protocol_valid = query_ssn_response is not None
        else:
            protocol_valid = False
    elif kind == "set_parameters":
        if cipher is not None:
            setup_parameters = parse_set_parameters_response(frame, cipher)
            protocol_valid = setup_parameters is not None
        else:
            protocol_valid = False
    elif kind == "reset_check":
        reset_check = parse_reset_check_response(frame)
        protocol_valid = reset_check is not None
    elif kind == "unbind":
        unbind_success = parse_unbind_response(frame)
        protocol_valid = unbind_success
    elif kind in {"push_data", "pull_glucose"} and checksum_valid and len(frame) in _KNOWN_PUSH_FRAME_LENGTHS:
        glucose_id = int.from_bytes(frame[1:3], byteorder="little")
        selected_cipher = cipher
        if selected_cipher is None and auto_infer_cipher:
            candidate_ciphers = infer_ct5_cipher_candidates(frame)
            if candidate_ciphers:
                selected_cipher = candidate_ciphers[0]
        if selected_cipher is not None:
            if kind == "push_data":
                glucose = decode_ct5_current_glucose(frame, selected_cipher)
            else:
                glucose = decode_ct5_pull_glucose(frame, selected_cipher)
            glucose_records = (glucose,)
            glucose_id = glucose.glucose_id
    elif kind == "fast_pull" and checksum_valid:
        selected_cipher = cipher
        if selected_cipher is None and auto_infer_cipher and len(frame) > 4:
            candidate_ciphers = infer_ct5_cipher_candidates(frame)
            if candidate_ciphers:
                selected_cipher = candidate_ciphers[0]
        if selected_cipher is not None and len(frame) > 4:
            glucose_records = decode_ct5_fast_pull_series(frame, selected_cipher)
            if glucose_records:
                glucose = glucose_records[-1]
                glucose_id = glucose.glucose_id

    return ParsedMessage(
        opcode=opcode,
        kind=kind,
        raw=frame,
        checksum_valid=checksum_valid,
        protocol_valid=protocol_valid,
        glucose_id=glucose_id,
        glucose=glucose,
        glucose_records=glucose_records,
        candidate_ciphers=candidate_ciphers,
        transmitter_version=transmitter_version,
        check_response=check_response,
        reset_check=reset_check,
        set_id_response=set_id_response,
        query_ssn_response=query_ssn_response,
        setup_parameters=setup_parameters,
        unbind_success=unbind_success,
    )


def infer_ct5_glucose_timestamp(
    init_begin: datetime,
    glucose_id: int,
    *,
    reference_time: datetime | None = None,
) -> datetime:
    if glucose_id < 0:
        raise ValueError("glucose_id must be non-negative")
    if reference_time is None:
        reference_time = datetime.now(tz=init_begin.tzinfo) if init_begin.tzinfo else datetime.now()

    base = init_begin + timedelta(minutes=(glucose_id + 1) * 3)
    if init_begin.tzinfo is not None and reference_time.tzinfo is not None:
        init_offset = init_begin.utcoffset() or timedelta()
        reference_offset = reference_time.utcoffset() or timedelta()
        base += reference_offset - init_offset
    if glucose_id > 0:
        base = base.replace(second=reference_time.second)
    if base > reference_time:
        return reference_time
    return base
