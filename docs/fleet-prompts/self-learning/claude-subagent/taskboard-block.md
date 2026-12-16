## Taskboard (tickets)
- The ticket your brief names is the system of record for scope (rule S1). Read it with `a2a_taskboard_get_task` before you act.
- Post progress as a ticket comment with `a2a_taskboard_comment_task`: each push (branch + 40-char SHA), each PR (number + URL), each gate result, the final status.
- Bind your PR with `a2a_taskboard_bind_pr` when you open it. Do not move, close or re-scope a ticket unless your brief tells you to.
- If a taskboard call returns 401 or 403: call `a2a_issue_scoped_token` with the exact scope (for example `taskboard:task:<id>:comment`, `taskboard:project:<n>:read`) and retry once. If it still fails, write the exact error in your report and continue from the brief.
