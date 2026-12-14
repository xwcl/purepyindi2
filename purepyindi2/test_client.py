import datetime
import json
import math
import pytest
from . import constants
from .client import _dumps_json, _dumps_json_stdlib

SAMPLE = {
    'state': constants.PropertyState.OK,
    'switch': constants.SwitchState.ON,
    'timestamp': datetime.datetime(2019, 8, 13, 22, 45, 17, 867692, tzinfo=datetime.timezone.utc),
    'bad': constants.InvalidValue('garbage'),
    'nums': [1.5, math.nan, math.inf, -math.inf],
}
EXPECTED = {
    'state': constants.PropertyState.OK.value,
    'switch': constants.SwitchState.ON.value,
    'timestamp': '2019-08-13T22:45:17.867692+00:00',
    'bad': 'garbage',
    'nums': [1.5, None, None, None],
}

def test_dumps_json_stdlib():
    out = _dumps_json_stdlib(SAMPLE)
    assert isinstance(out, bytes)
    assert json.loads(out) == EXPECTED

def test_dumps_json_fastsimdjson():
    pytest.importorskip('fastsimdjson')
    out = _dumps_json(SAMPLE)
    assert isinstance(out, bytes)
    assert json.loads(out) == EXPECTED

def test_unknown_type_raises():
    with pytest.raises(TypeError):
        _dumps_json_stdlib({'x': object()})
