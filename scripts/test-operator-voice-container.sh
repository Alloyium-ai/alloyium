#!/usr/bin/env bash
# Exercise only disposable private volumes. The fixture has no fleet or phone access.
set -euo pipefail
image="${1:?verified candidate image required}"
run_id="voice-fixture-$(cat /proc/sys/kernel/random/uuid)"
input="$run_id-input"
identity="$run_id-identity"
state="$run_id-state"
backup="$run_id-backup"
cleanup() {
  for volume in "$input" "$identity" "$state" "$backup"; do
    docker volume rm "$volume" >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT
for volume in "$input" "$identity" "$state" "$backup"; do
  docker volume create --label "alloyium.operator-voice.fixture=$run_id" "$volume" >/dev/null
done
docker run --rm --network none --user 0:0 --mount "type=volume,source=$input,target=/input" "$image" bun -e '
  const fs=require("node:fs"),crypto=require("node:crypto");
  fs.chmodSync("/input",0o700);fs.chownSync("/input",1000,1000);
  const files=[{name:"credential",target:"identity",text:"synthetic-voice-only"},{name:"floor.json",target:"state",text:"7"}];
  for(const row of files){fs.writeFileSync("/input/"+row.name,row.text,{mode:0o600});fs.chownSync("/input/"+row.name,1000,1000)}
  fs.writeFileSync("/input/manifest.json",JSON.stringify({schema:"alloyium.operator-voice.enrollment.v1",files:files.map(row=>({name:row.name,target:row.target,sha256:crypto.createHash("sha256").update(row.text).digest("hex")}))}),{mode:0o600});
  fs.chownSync("/input/manifest.json",1000,1000);
'
initialize() {
  docker run --rm --network none --read-only --user 0:0 --cap-drop ALL \
    --cap-add CHOWN --cap-add DAC_OVERRIDE --cap-add FOWNER --security-opt no-new-privileges:true \
    --mount "type=volume,source=$input,target=/input,readonly" \
    --mount "type=volume,source=$identity,target=/identity" \
    --mount "type=volume,source=$state,target=/state" \
    --mount "type=volume,source=$backup,target=/backup" \
    "$image" bun /app/main.js --materialize --input /input --input-owner 1000 --identity-root /identity --state-root /state --backup-root /backup
}
initialize
docker run --rm --network none --read-only --user 10001:10001 --cap-drop ALL \
  --security-opt no-new-privileges:true --mount "type=volume,source=$identity,target=/identity,readonly" \
  --mount "type=volume,source=$state,target=/state" "$image" bun -e '
    const fs=require("node:fs"),{Database}=require("bun:sqlite");
    if(fs.readFileSync("/identity/credential","utf8")!=="synthetic-voice-only")throw Error("identity mismatch");
    const stat=fs.statSync("/identity/credential");if(stat.uid!==10001||(stat.mode&0o077))throw Error("identity permissions");
    fs.writeFileSync("/state/floor.json","9");
    const db=new Database("/state/recovery.sqlite",{create:true});db.exec("CREATE TABLE evidence(value TEXT);INSERT INTO evidence VALUES (\u0027retained-session\u0027)");db.close();fs.chmodSync("/state/recovery.sqlite",0o600);
  '
initialize
docker run --rm --network none --read-only --user 10001:10001 --cap-drop ALL \
  --mount "type=volume,source=$state,target=/state,readonly" "$image" bun -e '
    if(require("node:fs").readFileSync("/state/floor.json","utf8")!=="9")throw Error("consumer floor rolled back");
  '
docker run --rm --network none --read-only --user 10001:10001 --cap-drop ALL \
  --mount "type=volume,source=$state,target=/state" --mount "type=volume,source=$backup,target=/backup" \
  "$image" bun /app/main.js --snapshot --state /state/recovery.sqlite --destination /backup --busy-timeout 1000 --retention 2
docker run --rm --network none --read-only --user 10001:10001 --cap-drop ALL \
  --mount "type=volume,source=$backup,target=/backup,readonly" "$image" bun -e '
    const fs=require("node:fs"),{Database}=require("bun:sqlite"),crypto=require("node:crypto");
    const name=fs.readdirSync("/backup").find(name=>name.endsWith(".json"));const row=JSON.parse(fs.readFileSync("/backup/"+name,"utf8"));
    const bytes=fs.readFileSync("/backup/"+row.file);if(crypto.createHash("sha256").update(bytes).digest("hex")!==row.sha256)throw Error("snapshot hash");
    const db=new Database("/backup/"+row.file,{readonly:true});if(db.query("SELECT value FROM evidence").get().value!=="retained-session")throw Error("snapshot state");db.close();
  '
docker run --rm --network none --user 0:0 --mount "type=volume,source=$input,target=/input" "$image" bun -e '
  const fs=require("node:fs"),crypto=require("node:crypto");const file="/input/credential";
  fs.writeFileSync(file,"replacement");const plan=JSON.parse(fs.readFileSync("/input/manifest.json","utf8"));
  plan.files.find(row=>row.name==="credential").sha256=crypto.createHash("sha256").update("replacement").digest("hex");
  fs.writeFileSync("/input/manifest.json",JSON.stringify(plan));
'
if initialize > /dev/null 2>&1; then
  printf 'FAIL: a changed identity replaced an enrolled identity\n' >&2
  exit 1
fi
printf '{"status":"passed","private_materialization":true,"uid":10001,"consumer_floor_retained":true,"snapshot_restore":true,"identity_replacement_denied":true,"live_calls":0}\n'
