import type { ProjectNote, ProjectReview } from "./project-memory.ts"

export type ProjectState = "active" | "paused" | "completed" | "archived"
export type Priority = "high" | "normal" | "low"
export interface ProjectFeed {
  unit: string
  source: string
  projects: {
    id: number
    name: string
    description?: string
    updated?: number
  }[]
  epics: {
    id: number
    projectId: number | null
    title: string
    state: string
    updated?: number
    blocked?: number
  }[]
}
export interface Epic {
  id: string
  unit: string
  source: string
  externalId: number
  externalProject: number | null
  projectId?: string
  title: string
  state: string
  updated?: number
  blocked?: number
  manual?: boolean
}
export interface Project {
  id: string
  unit: string
  name: string
  goal: string
  owner: string
  agents: string[]
  priority: Priority
  state: ProjectState
  next: string
  nextOwner: string
  needsDecision: boolean
  blocker: string
  checkIn?: number
  dependsOn: string[]
  created: number
  updated: number
  version: number
  source: string
  externalId?: number
  sourceUpdated?: number
  customName?: boolean
  notes: ProjectNote[]
  review?: ProjectReview
}
export interface Portfolio {
  projects: Project[]
  epics: Epic[]
  seen: Record<string, Record<string, number>>
}
export interface ProjectView extends Omit<
  Project,
  "notes" | "review" | "customName" | "sourceUpdated"
> {
  notes: ProjectNote[]
  latestBlocker?: ProjectNote
  latestUpdate?: ProjectNote
  latestDecision?: ProjectNote
  latestHandoff?: ProjectNote
  epics: Epic[]
  canEdit: boolean
  canCheckpoint: boolean
  changed: boolean
  stale: boolean
  blocked: boolean
  flags: string[]
}
export interface ProjectPortfolio {
  projects: ProjectView[]
  unlinked: Epic[]
  units: { id: string; name: string }[]
}
