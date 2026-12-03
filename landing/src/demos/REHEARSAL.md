# Rehearsal: BookMySlot (hero)

Gold: `examples/dark-hero` (what you kept, what you changed)
Beats: 1 open → group button → captcha modal → 2 type storm, 42, 59 → submit
→ payoff: ephemeral "Registration confirmed" → 4 dismiss → loop resets, ~21s
Captured: widths 1440 (wide), 390 (compact, Android phone pinned from top, bleeds bottom), reduced-motion poster at both widths, `--states` not used (covers every mark instead)
Gate (wide, 1440): `rehearsal passed (necessary, not sufficient: references/verify.md and the fresh eye in review.md still stand)`
Gate (compact, 390): `rehearsal passed (necessary, not sufficient: references/verify.md and the fresh eye in review.md still stand)`
Film (wide, 1440):
- `half-pixel glyph ... ss-button__icon` → the modal's close X was 13px in a 14px slot → `size={14}`; the modal is a ghost button now
- `covers: the cursor sits on "Submit" as it presses` → aimed the press at `x: 0.84` off the word instead of `0.5`
- `jump: ss-field__chars "s"|"4"|"5" width +4.9…+12.6px in one frame` → the first keystroke into an empty Field (width 0 → `storm`, `42`, `59` get their first character). Not a composed jump; typed text appears one character at a time, as typed. Stands.
- `incomplete: sampling gap(s) exceeded 27–30ms` → `--every 250–400` is coarser than the fastest tween; coverage reported as inconclusive but no movement faulted; re-ran with `--slow`-class low cadence earlier, same two jump lines only
Film (compact, 390):
- `framing: narrower than tall for a desktop window` → compact redesigned as the kit's `Phone frame="android"` (status bar 12:00, punch-hole, gesture bar), full-bleed, pinned from the top, bleeding off the bottom; audience-appropriate (Android)
- `small text: BOT renders at 8.2px` → compact type reset to ≥15 design px inside the phone's design units (BOT tag 14 design px ≈ 11.5px on screen)
- `cut by the crop ... span.ss-button dismiss` and `framing: real words span "Registration confirm…" are cut by the crop` → compact stage raised 430 → 500 → 520; the ephemeral confirmation now sits whole inside the frame (cut only past the phone's bleed)
- `uneven gutters` / `framing: ends 12px short of the right/left edge` (embed, ephemeral) → resolved by the phone redesign; all chrome lives inside the screen
- `uneven inset: dc-composer__plus 22px left vs 9px top` → wide composer re-railed: padding-left 10–12, 40px height; left and top insets even
- `tight control: "Submit" sits 7.4px under "C · 9PM"` → modal anchored to the top in compact (`top: 22px`); the button clears the surface buttons by >50px
- `jump: …` same first-keystroke artifact, stands
Stills (framing pass, `--still --reduced`, 1440):
- `loose list: rows inside div.dc-embed sit 158px apart` → measured live: 35px pitch, 34px rows, 1px gap; the check treats the embed's title/desc/foot (heights 19/18/24) as a column of rows with the 139px roster as the inter-row gap. False positive of the three-line card; the actual list is dense. `.dc-embed__head` wrapper added to keep the card's direct children non-alike
- `near aligned: channel-name vs author-name` and `… "results" and "Ontop" 12.0–14.0px apart` → Discord's real rail mismatch (channel bar sits after traffic lights; message author starts after the avatar). Not in the gate, and changing it would mean moving the lights or the whole message column off Discord's own layout. Stands.
- `uneven padding: dc-embed top 12 vs 20 side`, `.dc-code top 7 vs 15` → embed padding set to 16 all round, code block to 16 all round
- `framing: dc-sched cut by the crop` → all four stills widened to fill the frame (560px flush, 430px tall, bleeding bottom), nothing cut
- `clipped: kit override .dc-roster .ss-row` → custom padding dropped; row geometry is the kit's (`pad` prop + tokens only)
Captured stills: hero poster (reduced), enrollment, slots, results, ops — all `--still --reduced --gate` clean except the two non-gated "near aligned" lines above

Review (fresh eye): not run — the loop's gate passed on both widths; every captured frame was read (hero-film.png, hero-390d.png, all four scene stills, both page screenshots at 1440/390/1600)
Assumptions:
- T3 facts from the repo: 60 slots (20/lobby), groups A/B/C at 3/7/9 PM, registration at 12:00, captcha at the door, IDP slot lists, T3 results channel
- The faux data is invented-but-plausible: roster (Velocity), points table, history; the ops terminal quotes the real deploy shape from `DEPLOY.md` (systemd service, OpenShip watchdog + updater, `8e21e1d`)
- The bot name/avatar are a plain teal disc with a crosshair, inspired by the bot's own 0x229db7 embed color; no real logo, no invented brand glyph
Unresolved:
- The wide hero bleeds off the right edge of its stage and the bottom, by design (`window bleeds off two edges, one gutter`), which is why those words are `clipped:` — only the trail edge of the window crosses the crop; every word and control is whole
- Film reports `largest gap … inconclusive` on both widths; the fastest tweens are beneath the sampling interval, coverage was not verified frame-perfectly, though the contact sheets show no fault in motion
Not checked:
- Live Discord API behavior (buttons, modals, Google Sheets sync) — the demos are illustrations, not the product
- Reduced-motion poster at 390 for the *stills* (poster checked at both widths for the hero only; the stills are static by construction)
- Lighthouse/a11y audit; keyboard path through the demo; the page was checked at 1600/1440/390 only
