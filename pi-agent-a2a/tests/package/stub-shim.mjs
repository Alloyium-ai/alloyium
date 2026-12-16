// Test-only shim implementing the live Redis bootstrap protocol. The parent
// supplies Redis (the fixture import); no legacy configuration env is read.
import net from 'node:net';
const address = new URL(process.env.A2A_CONFIG_REDIS_URL);
const client = new Redis({ url: `redis://${address.hostname}:${address.port}${address.pathname}`, timeoutMs: 5000 });
const config = JSON.parse(await client.call('GET', address.searchParams.get('key'))).config;
await client.quit();
const socket = net.createConnection(config.identity.coreSocket);
socket.on('connect', () => {
  socket.write(JSON.stringify({ fixture: 'identity', agent_id: config.identity.agentId }) + '\n');
  process.stdin.pipe(socket);
});
socket.pipe(process.stdout);
socket.on('error', () => process.exit(1));
socket.on('close', () => process.exit(0));
process.stdin.on('end', () => socket.end());
