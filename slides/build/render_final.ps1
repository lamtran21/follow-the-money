# Render the final deck to PDF and one PNG per slide (needs PowerPoint on Windows).
#   powershell -ExecutionPolicy Bypass -File slides/build/render_final.ps1
param([string]$deck = "$PSScriptRoot\..\Final_Presentation.pptx", [string]$out = "$PSScriptRoot\render_final")
$deck = (Resolve-Path $deck).Path
New-Item -ItemType Directory -Force $out | Out-Null; $out = (Resolve-Path $out).Path
Remove-Item "$out\*.png" -ErrorAction SilentlyContinue
$app = New-Object -ComObject PowerPoint.Application
$pres = $app.Presentations.Open($deck, $true, $false, $false)   # read-only, no window
$i=1; foreach ($s in $pres.Slides) { $s.Export("$out\s$i.png", "PNG", 1600, 900); $i++ }
$pres.SaveAs("$out\Final_Presentation.pdf", 32)                 # 32 = ppSaveAsPDF
$pres.Close()
if ($app.Presentations.Count -eq 0) { $app.Quit() }
"exported $($i-1) slides and PDF to $out"
