"""Reconstruct a private javac/java argument file from the clean main run."""
from pathlib import Path
import xml.etree.ElementTree as ET
import sys
where=Path(sys.argv[1]).resolve(strict=True)
xml=ET.parse(next(Path("target/surefire-reports").glob("TEST-*.xml")))
cp=xml.find('properties/property[@name="surefire.test.class.path"]').get("value")
with (where/"cp.args").open("x",encoding="utf8") as output:
    output.write('-classpath "' + where.as_posix() + ';' + cp.replace(chr(92),'/') + '"')
