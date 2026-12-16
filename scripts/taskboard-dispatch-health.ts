import {RedisClient} from 'bun'
import {taskboardDispatcherReady} from '../src/taskboard/taskboard_dispatch_readiness.ts'
const redis=new RedisClient(process.env.REDIS_URL!,{connectionTimeout:1000,autoReconnect:false,maxRetries:0})
const queueUrl=process.env.TASKBOARD_DISPATCH_ONESHOT_REDIS_URL?.trim()||process.env.REDIS_URL!
const queueRedis=queueUrl===process.env.REDIS_URL?redis:new RedisClient(queueUrl,{connectionTimeout:1000,autoReconnect:false,maxRetries:0})
try {
 const ready=await taskboardDispatcherReady({redis,queueRedis,env:process.env,bridgeReady:async()=>{
  try {return (await fetch(process.env.TASKBOARD_BRIDGE_READYZ_URL??'http://taskboard-event-bridge:18889/readyz',{signal:AbortSignal.timeout(1000)})).ok}
  catch{return false}
 }})
 process.exitCode=ready?0:1
}catch{process.exitCode=1}finally{if(queueRedis!==redis)queueRedis.close();redis.close()}
