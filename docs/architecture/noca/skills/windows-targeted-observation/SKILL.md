---
name: windows-targeted-observation
description: Targeted Windows desktop observation and UI Automation workflow for computer_use tasks. Use for finding specific Windows apps/controls with filtered Win32 discovery, compact actionable UIA snapshots, semantic ref actions, targeted text inspection, desktop screenshot fallback when needed, and concise non-redundant plans.
kind: planning
profiles: [computer_use]
---

Follow this observation and interaction hierarchy on Windows desktops to minimize token overhead and retries while preserving full accuracy, HIL approval gates, and verification rigor:

1. **Targeted Win32 Window Discovery First**
   - Always pass `query` and a small `limit` when discovering windows or roots:
     `accessibility(command="windows", query="<app-or-title-fragment>", limit=15)` (or `command="roots"` with `query` and `limit=15`).
   - Do NOT call unfiltered `accessibility(command="roots", limit=100)` unless a targeted `query` returned no matching window.

2. **Compact, Scoped UIA Snapshots**
   - Once you have a target `root_id`, capture a compact scoped actionable snapshot first:
     `accessibility(command="snapshot", root_id=<root_id>, scope="root", view="actionable", limit=25, fields=["name", "role", "value", "states"])` (or `scope="active_window"` when inspecting the foreground window).
   - Use `accessibility(command="search", state_id=<state_id>, query="<control-name>", limit=15)` to locate specific buttons, menus, or text editors inside the retained snapshot rather than expanding the entire tree.

3. **Targeted Text and Value Inspection**
   - Read text or control properties directly on specific refs using:
     `accessibility(command="read_text", state_id=<state_id>, ref=<ref>)` or
     `accessibility(command="inspect", state_id=<state_id>, ref=<ref>, fields=["name", "role", "value", "text", "states"])`.

4. **Semantic UIA References for Actions**
   - Prefer semantic targets `{"ref": "<ref>"}` from the retained accessibility snapshot when invoking `computer_action`.
   - Never mix semantic refs and visual coordinates in the same `computer_action` batch.
   - Never bypass or work around approval prompts; if an action requires human approval, let the runtime pause normally.

5. **Screenshot Fallback Only When Needed (Desktop Visual Root on Windows)**
   - First check whether the window title and targeted `accessibility` snapshot/inspection already answer the query without a screenshot.
   - When visual confirmation is still needed (e.g., canvas content, diff panes, custom-rendered widgets, or verifying which editor tab/file is open), call `computer(action="screenshot")` **without** passing a `windows-win32`/`windows_uia` window `root_id` (on Windows NOCA `v0.0.2`, `computer` only accepts desktop/display visual roots and rejects Win32/UIA window `root_id`s with `root_not_found`).
   - Do not call `computer(action="screen")` unless display geometry is explicitly required, and only pass an observation ID containing an actual PNG artifact to `inspect_image` or `zoom_screenshot`.

6. **Avoid Redundant Retrieval and Citation Errors**
   - Do not repeatedly paginate prior steps with `step_details` when you already hold fresh evidence in the current step.
   - When calling `terminate`, pass ONLY exact observation IDs captured in the current step inside `evidence` (no prose or prior-step IDs); place all summaries and explanations inside `conclusion` and `facts`.

## Planning

- Combine observation and concise summary into a single `computer_use` step whenever one step can observe the target and finish the objective.
- Do NOT create separate reporting-only, extraction-only, or summarization-only steps (such as `step_summarize` or `extract_window_info`); the orchestrator assembles the final response from step conclusions.
- Assign `windows-targeted-observation` to `computer_use` steps that inspect or interact with specific Windows applications.
- Keep step count minimal: only split into multiple steps when actions genuinely cross profiles (`computer_use`, `browser_use`, `terminal_use`) or depend on an intermediate approval/outcome.

## Verification

- Verify requested observations or UI changes using fresh evidence from the executing step (`accessibility` targeted `read_text`/`inspect` or `computer` screenshot when visual confirmation was needed).
- Confirm that read-only tasks performed zero mutating actions (`computer_action`, `browser`, mutating `terminal`) and left desktop state unchanged.
- Confirm that mutating tasks cite actual post-action state evidence rather than assuming success from an HTTP OK envelope.
