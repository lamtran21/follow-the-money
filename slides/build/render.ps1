param([string]$deck, [string]$out)
New-Item -ItemType Directory -Force $out | Out-Null; Remove-Item "$out\*.png" -ErrorAction SilentlyContinue
$app = New-Object -ComObject PowerPoint.Application
$pres = $app.Presentations.Open($deck, $true, $false, $false)   # read-only, no window
$i=1; foreach ($s in $pres.Slides) { $s.Export("$out\s$i.png", "PNG", 1600, 900); $i++ }
$pres.Close()
# never close the user's own PowerPoint session: quit only if nothing else is open
if ($app.Presentations.Count -eq 0) { $app.Quit() }
"exported $($i-1); other presentations still open: $($app.Presentations.Count)"
