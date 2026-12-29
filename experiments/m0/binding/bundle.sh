#!/bin/sh
# Assemble a disposable macOS backend app from a standalone installation staged by the caller.
set -eu
app="$1"
src="$2"
res="$app/Contents/Resources"
mkdir -p "$app/Contents/MacOS"
cp -R "$src/pb_tokei" "$res/python/lib/python3.15/site-packages/"
cp binding/bundle_check.py "$res/"
cat > "$app/Contents/MacOS/Probe" <<'EXEC'
#!/bin/sh
set -eu
res="$(dirname "$0")/../Resources"
exec "$res/python/bin/python3" -I -B "$res/bundle_check.py"
EXEC
chmod +x "$app/Contents/MacOS/Probe"
cat > "$app/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>CFBundleIdentifier</key><string>local.tokeiflow.m0probe</string>
<key>CFBundleExecutable</key><string>Probe</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>CFBundleName</key><string>M0</string>
</dict></plist>
PLIST
