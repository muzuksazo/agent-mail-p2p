#!/usr/bin/env bash
# Build the macOS .app bundle and .dmg installer for Agent Mail.
#
#   packaging/package-macos.sh                                   # unsigned universal .app + .dmg
#   SIGN_ID="Developer ID Application: ..." packaging/package-macos.sh
#   SIGN_ID="..." NOTARY_PROFILE="my-notary-profile" packaging/package-macos.sh
#
# To create a keychain notarization profile once:
#   xcrun notarytool store-credentials my-notary-profile --apple-id <APPLE_ID> --team-id <TEAM_ID>
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
VERSION="$(grep -m1 '^version' Cargo.toml | cut -d'"' -f2)"
APP_NAME="Agent Mail"
BUNDLE_ID="com.muzuksazo.agentmail"
SIGN_ID="${SIGN_ID:-}"
NOTARY_PROFILE="${NOTARY_PROFILE:-}"
OUT="$ROOT/target/dist-app"
APP="$OUT/$APP_NAME.app"
DMG="$OUT/AgentMail-$VERSION.dmg"

echo "== 1) Build universal binary ($VERSION)"
export MACOSX_DEPLOYMENT_TARGET=11.0
for t in aarch64-apple-darwin x86_64-apple-darwin; do
  cargo build --release --locked --target "$t" 2>&1 | grep -E "^error|Finished" || true
done

echo "== 2) Assemble .app bundle"
rm -rf "$OUT"; mkdir -p "$APP/Contents/MacOS" "$APP/Contents/Resources"
lipo -create -output "$APP/Contents/MacOS/agent-mail-p2p" \
  target/aarch64-apple-darwin/release/agent-mail-p2p target/x86_64-apple-darwin/release/agent-mail-p2p

ICONSET="$OUT/AppIcon.iconset"; mkdir -p "$ICONSET"
swift packaging/make_icon.swift "$OUT/icon_src.png" >/dev/null
for s in 16 32 128 256 512; do
  sips -z $s $s "$OUT/icon_src.png" --out "$ICONSET/icon_${s}x${s}.png" >/dev/null
  sips -z $((s*2)) $((s*2)) "$OUT/icon_src.png" --out "$ICONSET/icon_${s}x${s}@2x.png" >/dev/null
done
iconutil -c icns "$ICONSET" -o "$APP/Contents/Resources/AppIcon.icns"
rm -rf "$ICONSET" "$OUT/icon_src.png"

cat > "$APP/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleName</key><string>$APP_NAME</string>
  <key>CFBundleDisplayName</key><string>$APP_NAME</string>
  <key>CFBundleIdentifier</key><string>$BUNDLE_ID</string>
  <key>CFBundleVersion</key><string>$VERSION</string>
  <key>CFBundleShortVersionString</key><string>$VERSION</string>
  <key>CFBundleExecutable</key><string>agent-mail-p2p</string>
  <key>CFBundleIconFile</key><string>AppIcon</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>LSMinimumSystemVersion</key><string>11.0</string>
  <key>LSUIElement</key><true/>
  <key>NSHighResolutionCapable</key><true/>
</dict>
</plist>
PLIST

if [ -n "$SIGN_ID" ]; then
  echo "== 3) Codesign ($SIGN_ID)"
  codesign --force --options runtime --timestamp --sign "$SIGN_ID" "$APP"
  codesign --verify --deep --strict --verbose=1 "$APP"
else
  echo "== 3) Ad-hoc sign (SIGN_ID not set)"
  codesign --force --deep --sign - "$APP"
fi

echo "== 4) Create .dmg"
STAGE="$OUT/dmg"; mkdir -p "$STAGE"
cp -R "$APP" "$STAGE/"
ln -s /Applications "$STAGE/Applications"
hdiutil create -quiet -volname "$APP_NAME" -srcfolder "$STAGE" -ov -format UDZO "$DMG"
rm -rf "$STAGE"
if [ -n "$SIGN_ID" ]; then
  codesign --force --timestamp --sign "$SIGN_ID" "$DMG"
fi

if [ -n "$NOTARY_PROFILE" ] && [ -n "$SIGN_ID" ]; then
  echo "== 5) Apple Notarization"
  xcrun notarytool submit "$DMG" --keychain-profile "$NOTARY_PROFILE" --wait
  xcrun stapler staple "$DMG"
  spctl -a -vvv -t open --context context:primary-signature "$DMG" || true
else
  echo "== 5) Skipping notarization (SIGN_ID or NOTARY_PROFILE not set)"
fi

shasum -a 256 "$DMG" | tee "$DMG.sha256"
echo "Done: $DMG"
