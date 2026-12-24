"""From a compiled MBDC checkout after the gated main suite."""
import os
import xml.etree.ElementTree as ET
from pathlib import Path

scratch = Path(__file__).resolve().parent
xml = next(Path("target/surefire-reports").glob("TEST-*.xml"))
values = ET.parse(xml).find('.//property[@name="java.class.path"]').get('value')
files = [scratch] + [Path(p) for p in values.split(os.pathsep)]
assert all(f.exists() for f in files)
path = os.pathsep.join(f.as_posix() for f in files)
(scratch / "cp.args").write_text('-classpath "' + path + '"',encoding="utf8")
