import { chmodSync, existsSync, lstatSync, mkdirSync, realpathSync, openSync, closeSync } from 'node:fs'
import { dirname, resolve } from 'node:path'

/** Secure the directory and every existing SQLite file BEFORE opening WAL mode. */
export function secureRecoveryDatabasePath(path: string): void {
  if(path === ':memory:') return
  const full=resolve(path), directory=dirname(full), uid=process.getuid?.()
  mkdirSync(directory,{recursive:true,mode:0o700})
  const parent=lstatSync(directory)
  if(!parent.isDirectory() || parent.isSymbolicLink() || parent.uid!==uid || (parent.mode&0o022) || realpathSync(directory)!==directory)throw new Error('recovery_storage_directory_unsafe')
  chmodSync(directory,0o700)
  if(!existsSync(full)){const fd=openSync(full,'wx',0o600);closeSync(fd)}
  for(const file of [full,full+'-wal',full+'-shm']) {
    if(!existsSync(file))continue
    const stat=lstatSync(file)
    if(!stat.isFile() || stat.isSymbolicLink() || stat.uid!==uid || (stat.mode&0o022))throw new Error('recovery_storage_file_unsafe')
    chmodSync(file,0o600)
  }
}
