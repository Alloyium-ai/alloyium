import { researchInstructionBundle } from '../src/research/research_instruction_bundle.ts'
const args = process.argv.slice(2)
if (args.length < 1 || args.length > 2 || (args[1] && args[1] !== '--include-bootstrap')) throw new Error('research_profile_proof_arguments')
const { bootstrap, ...proof } = researchInstructionBundle(args[0]!)
console.log(JSON.stringify({ schema: 'alloyium.research.profile-proof.v1', peerId: args[0], ...proof,
  bootstrapBytes: Buffer.byteLength(bootstrap), ...(args[1] ? { bootstrap } : {}) }))
