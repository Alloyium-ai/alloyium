// Trusted reference recipe. This file is the entire guest-facing example.
// In a real run, host APIs return only policy-approved structured fields.
export async function run(api, input) {
  const tasks = await api.taskboard.epicTasks(input);
  const active = tasks.filter(t => t.status !== "Done");
  const byId = new Map(tasks.map(t => [t.id, t.status]));
  const blocked = [];
  for (const task of active) {
    const edges = await api.taskboard.dependencies({task_id: task.id});
    const blockers = new Set();
    for (const edge of edges) {
      if (edge.type !== "blocked_by" || edge.direction !== "outbound") continue;
      if (!byId.has(edge.target)) throw new Error("INCOMPLETE");
      if (byId.get(edge.target) !== "Done") blockers.add(edge.target);
    }
    if (blockers.size) blocked.push({
      task: task.id, by: [...blockers].sort((a, b) => a - b)
    });
  }
  return {examined: active.length, blocked: blocked.sort((a, b) => a.task - b.task)};
}
