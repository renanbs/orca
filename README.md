# Evidence for stablyai/orca#60720

Fixes stablyai/orca#60272: the Antigravity submenu kept the effort level the user
picked for that launch, so reopening the menu showed the old level instead of the
default.

Both screenshots come from the real picker components mounted by the repo's
component-fixture harness (`pnpm fixtures:shot`), with `runLaunch` stubbed to
accept the launch. No live agent, account, or real data is involved.

## Reproduction

1. Open the `+` menu and the **Antigravity** submenu.
2. Move the effort slider to a non-default level (**High**).
3. Click **Launch terminal**.
4. Reopen the **Antigravity** submenu.

## Before (`origin/main`)

The effort level selected for the previous launch is still there.

![Before](before.png)

## After (this PR)

The submenu starts from the default again, like the prompt draft it sits beside.

![After](after.png)

## Side by side

![Side by side](side-by-side.png)
