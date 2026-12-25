#!/usr/bin/env bash
# Builds the release APK (Hermes bytecode) of framework/languages/node/test/react-native/app from
# the built workspace packages: framework-node-react-native-build.sh <work directory> <apk>
# The Android project itself comes from the React Native community template.
set -euo pipefail
node_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../framework/languages/node" && pwd)"
work="${1}"
apk="${2}"
app="${work}/app"
mkdir -p "${app}" "${work}/packages"

cp "${node_root}"/test/react-native/app/* "${node_root}/test/support/stream-endpoint-cases.js" "${app}/"
version="$(node -p "require('${app}/package.json').dependencies['react-native']")"
(cd "${work}" && npm pack --silent "@react-native-community/template@${version}" >/dev/null)
tar -xzf "${work}"/react-native-community-template-*.tgz -C "${work}"
template="${work}/package/template"
cp -R "${template}/android" "${template}/app.json" "${template}/babel.config.js" \
  "${template}/metro.config.js" "${app}/"
# A release build refuses ws:// unless the application allows cleartext traffic.
manifest="${app}/android/app/src/main/AndroidManifest.xml"
sed -i 's|<application|<application android:usesCleartextTraffic="true"|' "${manifest}"
grep -q usesCleartextTraffic "${manifest}"

for package in stream-wire stream-connector framework-codec-protobuf framework-codec-msgpack; do
  npm pack --silent "${node_root}/packages/${package}" --pack-destination "${work}/packages" >/dev/null
done
cd "${app}"
npm install --no-audit --no-fund "${work}"/packages/*.tgz
npx pbjs -t static-module -w commonjs -o messages.js messages.proto
bash android/gradlew -p android --no-daemon --console=plain \
  -PreactNativeArchitectures=x86_64 assembleRelease
cp android/app/build/outputs/apk/release/app-release.apk "${apk}"
# Hermes bytecode starts with this magic number; a JavaScript text bundle does not.
magic="$(unzip -p "${apk}" assets/index.android.bundle | head -c 4 | od -An -tx1 | tr -d ' ' || true)"
[ "${magic}" = c61fbc03 ] || { echo "the bundle is not Hermes bytecode: ${magic}" >&2; exit 1; }
