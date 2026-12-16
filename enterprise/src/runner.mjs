// Only the immutable distribution recipe is loaded. Input is projected data.
import {run} from "./blockers.mjs"
let raw=""
for await(const bytes of process.stdin){raw+=bytes;if(raw.length>131072)process.exit(2)}
const {tasks,edges,input}=JSON.parse(raw)
const report=await run({taskboard:{
 epicTasks:async()=>tasks,dependencies:async({task_id})=>edges[task_id]
}},input)
process.stdout.write(JSON.stringify(report))
