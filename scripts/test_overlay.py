#!/usr/bin/env python3
import json
import pathlib
import sys
root=pathlib.Path(__file__).resolve().parent.parent
replace={str(root/'src'/p.relative_to(root/'tests'/'testdata')):str(p) for p in (root/'tests'/'testdata').rglob('*_test.go')}
pathlib.Path(sys.argv[1]).write_text(json.dumps({'Replace':replace}))
