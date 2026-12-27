# Isolated consumer probes

Use the revisions in the accompanying consumer boundary report and MBDC Java 21. Disable external egress. Reuse the fresh disposable directory from the wire probes README, including its runtime classpath from Surefire and the extra SupplementProbe and HistoryMonitor files. Set $q, $g and $s to the three downstream checkout roots with the reviewed Java sources. Set $probes to this directory and $extra to the sibling wire probe directory. Supply $cache as the offline Maven repository. No Maven project in the downstream trees is executed. No network is needed beyond loopback. These commands create classes in a new scratch directory only.

```powershell
$build = Join-Path $work ('consumers-' + [guid]::NewGuid())
New-Item -ItemType Directory -Path $build | Out-Null
Set-Location -LiteralPath $build
New-Item -ItemType Directory -Path classes | Out-Null
$libs = @(
    "$cache/com/fasterxml/jackson/core/jackson-annotations/2.21/jackson-annotations-2.21.jar",
    "$cache/tools/jackson/core/jackson-databind/3.1.8/jackson-databind-3.1.8.jar",
    "$cache/tools/jackson/core/jackson-core/3.1.8/jackson-core-3.1.8.jar",
    "$cache/org/apache/commons/commons-math3/3.6.1/commons-math3-3.6.1.jar"
)
$all = ("$build/classes;" + ($libs -join ';') + ';' + $cp).Replace('\','/')
$roots = "$q/src/main/java;$g/src/main/java;$s/src/main/java".Replace('\','/')
$utf = [Text.UTF8Encoding]::new($false)
[IO.File]::WriteAllText("$build/runtime.args",'-cp "' + $all + '"',$utf)
[IO.File]::WriteAllText("$build/build.args",'-encoding UTF-8 -proc:none -implicit:class -d classes -cp "' + $all + '" -sourcepath "' + $roots + '"',$utf)
[IO.File]::WriteAllText("$build/SupplementProbe.java",[IO.File]::ReadAllText("$extra/SupplementProbe.java").Replace("`r`n","`n"),$utf)
[IO.File]::WriteAllText("$build/add.patch",[IO.File]::ReadAllText("$probes/company.patch").Replace("`r`n","`n"),$utf)
git apply --no-index -p0 add.patch
if ($LASTEXITCODE) { throw 'Supplement mismatch' }
javac -J-Xmx180m "-J-XX:ActiveProcessorCount=2" "@build.args" "$probes/ContractProbe.java" "$probes/ShadowProbe.java" SupplementProbe.java "$extra/HistoryMonitor.java"
if ($LASTEXITCODE) { throw 'Consumer compilation failed' }
java -Xmx224m "-XX:ActiveProcessorCount=2" "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" "@runtime.args" com.zerored.gmie.integration.ContractProbe
if ($LASTEXITCODE) { throw 'Contract probe failed' }
java -Xmx224m "-XX:ActiveProcessorCount=2" "-Duser.timezone=UTC" "-Djava.net.preferIPv4Stack=true" "-Djdk.httpclient.HttpClient.log=requests" "@runtime.args" com.marketdata.dhan.SupplementProbe
if ($LASTEXITCODE) { throw 'Company probe failed' }
```

The actual execution used the same sources with incremental Javac compilation into one directory. The extra company hook ran on both synthetic committed company receipts, before the separate QFAE shadow check was added. The hook itself is unchanged. It never starts GMIE. Passing the legacy clock check confirms the observed compatibility gap. Keep request logging confined to the synthetic HTTP fixture.
