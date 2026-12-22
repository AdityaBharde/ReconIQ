"""Live Ollama quality check against known and absent evidence."""
import os
import sys
from unittest.mock import patch
from reconiq.web.api import assistant

batch=sys.argv[1]
if not os.environ.get('OLLAMA_MODEL'):
    raise ValueError('Set OLLAMA_MODEL')
for key,rule in [('2','DATE'),('11','MISMATCH')]:
    result=assistant(batch,key)
    assert rule in result['evidence'] and len(result['sources'])==3
    assert result.get('model_priority') in result['evidence'].splitlines(),result
    assert rule in result['model_priority']
    print(key,rule,result['model_priority'])
with patch('reconiq.web.api.httpx.post') as call:
    assert assistant(batch,'13')=={'evidence':'Insufficient evidence'}
    assert assistant('unknown','1')=={'evidence':'Insufficient evidence'}
    call.assert_not_called()
    call.return_value.json.return_value={'response':'{"index":999}'}
    assert 'model_priority' not in assistant(batch,'11')
print('Abstention and out-of-range model output verified')
