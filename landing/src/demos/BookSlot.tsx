import { Bell, ChevronLeft, Gift, Hash, Plus, Users, X } from 'lucide-react'
import { Button, Check, Collapse, Field, Phone, Stage, Window, type Act } from '../../kit'
import { BotMark, BotMeta, ChannelLead, Sidebar } from './parts'

// BookMySlot, the noon rush. A team opens #book-my-slot, picks their group,
// clears the captcha and gets a lobby. The confirmation is ephemeral: it
// leaves when its dismiss is clicked, which is also the loop's reset.

type S = {
  modal: boolean
  focus: 0 | 1 | 2 | 3
  word: string
  sum1: string
  sum2: string
  confirmed: boolean
}

const initial: S = { modal: false, focus: 0, word: '', sum1: '', sum2: '', confirmed: false }
const poster: S = { ...initial, word: 'storm', sum1: '42', sum2: '59', confirmed: true }

const REST = { wide: { x: 636, y: 424 }, compact: { x: 310, y: 436 } }

const COUNTS = [
  { group: 'A', time: '3PM', filled: 18 },
  { group: 'B', time: '7PM', filled: 12 },
  { group: 'C', time: '9PM', filled: 5 },
]

const TAKEN = COUNTS.reduce((n, c) => n + c.filled, 0)

async function script(a: Act<S>) {
  await a.wait(800)
  a.mark('open')

  // The group button opens Discord's modal. Wait for the entrance to land.
  await a.move({ at: 'group-b', x: 0.55, y: 0.55 })
  await a.wait(240)
  await a.click()
  await a.set({ modal: true })
  await a.wait(650)
  a.mark('modal')

  await a.move('cap-1')
  await a.wait(180)
  await a.click()
  await a.set({ focus: 1 })
  await a.wait(250)
  await a.type('word', 'storm', { interval: 28 })
  await a.wait(160)

  await a.move('cap-2')
  await a.wait(120)
  await a.click()
  await a.set({ focus: 2 })
  await a.wait(200)
  await a.type('sum1', '42', { interval: 60 })
  await a.wait(140)

  await a.move('cap-3')
  await a.wait(120)
  await a.click()
  await a.set({ focus: 3 })
  await a.wait(180)
  await a.type('sum2', '59', { interval: 60 })
  await a.wait(240)

  await a.move({ at: 'submit', x: 0.84, y: 0.5 })
  await a.wait(260)
  a.mark('submit')
  await a.click()
  await a.wait(160)
  await a.set({ modal: false })
  await a.wait(280)
  await a.set({ confirmed: true, focus: 0 })
  await a.wait(700)
  a.mark('confirm')

  // Only you can see this: the message holds, then its owner dismisses it.
  await a.wait(1800)
  await a.move({ at: 'dismiss', x: 0.5, y: 0.5 })
  await a.wait(320)
  a.mark('dismiss')
  await a.click()
  await a.set({ confirmed: false })
  await a.wait(500)
  await a.set({ word: '', sum1: '', sum2: '' })
  await a.move(REST)
  await a.wait(500)
  a.mark('done')
}

function ChatBody({ s }: { s: S }) {
  return (
    <div className="dc-chat">
      <div className="dc-msg">
        <BotMark size={40} />
        <div className="dc-msg__main">
          <BotMeta time="Today at 12:00" />
          <div className="dc-embed">
            <div className="dc-embed__head">
              <div className="dc-embed__title">BookMySlot</div>
              <div className="dc-embed__desc">
                <strong>OPENS AT 12 PM</strong>
                <br />
                Pick a group for today&apos;s T3 scrims. One lobby per team.
                <br />
                Captcha at the door.
              </div>
            </div>
            <div className="dc-buttons">
              {COUNTS.map((c) => (
                <Button
                  key={c.group}
                  size="large"
                  className="dc-btn"
                  data-target={c.group === 'B' ? 'group-b' : undefined}
                >
                  {`Group ${c.group} · ${c.time}`}
                </Button>
              ))}
            </div>
            <div className="dc-counts">
              <span>
                <b>{TAKEN}</b> / 60 slots taken today
              </span>
            </div>
          </div>
        </div>
      </div>

      <div className="dc-eph-slot">
        <Collapse open={s.confirmed} reveal="drop" from="below">
          <div className="dc-eph">
            <div className="dc-eph__flag">
              <span>Only you can see this</span>
              <Button
                variant="ghost"
                size="small"
                className="dc-dismiss"
                icon={<X size={12} strokeWidth={2.2} />}
                data-target="dismiss"
                aria-label="Dismiss message"
              />
            </div>
            <div className="dc-eph__body">
              <Check on size={18} />
              <span>
                Registration confirmed for <b>Velocity</b> in Group B → Lobby 1.
              </span>
            </div>
          </div>
        </Collapse>
      </div>

      <div className="dc-composer">
        <span className="dc-composer__plus">
          <Plus size={13} strokeWidth={2.6} aria-hidden />
        </span>
        <span className="dc-composer__ph">Message #book-my-slot</span>
        <Gift size={15} strokeWidth={2} aria-hidden />
      </div>
    </div>
  )
}

function DroidBody({ s }: { s: S }) {
  return (
    <div className="dc-droid">
      <div className="dc-droid__bar">
        <ChevronLeft size={30} strokeWidth={2} aria-hidden />
        <span className="dc-droid__ch">
          <Hash size={24} strokeWidth={2.6} aria-hidden />
          book-my-slot
        </span>
        <span className="dc-droid__icons">
          <Bell size={22} strokeWidth={2} aria-hidden />
          <Users size={24} strokeWidth={2} aria-hidden />
        </span>
      </div>
      <div className="dc-droid__chat">
        <div className="dc-droid__who">
          <BotMark size={46} />
          <span className="dc-droid__name">Ontop</span>
          <span className="dc-tag">BOT</span>
          <span className="dc-droid__time">Today at 12:00</span>
        </div>
        <div className="dc-embed dc-droid__embed">
          <div className="dc-embed__head">
            <div className="dc-embed__title">BookMySlot</div>
            <div className="dc-embed__desc">
              <strong>OPENS AT 12 PM</strong>
              <br />
              Pick a group for today&apos;s T3 scrims. One lobby per team.
              <br />
              Captcha at the door.
            </div>
          </div>
          <div className="dc-droid__buttons">
            {COUNTS.map((c) => (
              <Button
                key={c.group}
                size="large"
                className="dc-btn dc-droid__btn"
                data-target={c.group === 'B' ? 'group-b' : undefined}
              >
                {`${c.group} · ${c.time}`}
              </Button>
            ))}
          </div>
          <div className="dc-droid__counts">
            <b>{TAKEN}</b> / 60 slots taken today
          </div>
        </div>

        <div className="dc-droid__ephslot">
          <Collapse open={s.confirmed} reveal="drop" from="below">
            <div className="dc-eph dc-droid__eph">
              <div className="dc-eph__flag">
                <span>Only you can see this</span>
                <Button
                  variant="ghost"
                  size="small"
                  className="dc-dismiss dc-droid__dismiss"
                  icon={<X size={12} strokeWidth={2.2} />}
                  data-target="dismiss"
                  aria-label="Dismiss message"
                />
              </div>
              <div className="dc-eph__body">
                <Check on size={22} />
                <span>
                  Registration confirmed for <b>Velocity</b> in Group B → Lobby 1.
                </span>
              </div>
            </div>
          </Collapse>
        </div>
      </div>
    </div>
  )
}

export function BookSlot() {
  return (
    <Stage<S>
      width={720}
      height={440}
      compact={{ below: 600, width: 358, height: 520 }}
      theme="dark"
      initial={initial}
      poster={poster}
      script={script}
      cursor={{ at: REST }}
      className="dsc book"
    >
      {(s, _rect, layout) => {
        const compact = layout === 'compact'
        const captcha = (
          <>
            <div className="dc-scrim" data-show={s.modal || undefined} />
            <div className="dc-modal" data-show={s.modal || undefined} role="dialog" aria-label="Captcha">
              <div className="dc-modal__head">
                <span>Let&apos;s fill in a captcha real quick!</span>
                <Button variant="ghost" size="medium" icon={<X size={14} strokeWidth={2.2} />} aria-label="Close" />
              </div>
              <div className="dc-modal__body">
                <Field
                  label="Type this beneath: storm"
                  value={s.word}
                  placeholder="storm"
                  focused={s.focus === 1}
                  box={{ 'data-target': 'cap-1', 'data-cursor': 'ibeam' }}
                />
                <Field
                  label="17 + 25"
                  value={s.sum1}
                  placeholder="Answer this easyyyy summation 1"
                  focused={s.focus === 2}
                  box={{ 'data-target': 'cap-2', 'data-cursor': 'ibeam' }}
                />
                <Field
                  label="38 + 21"
                  value={s.sum2}
                  placeholder="Answer this easyyyy summation 2"
                  focused={s.focus === 3}
                  box={{ 'data-target': 'cap-3', 'data-cursor': 'ibeam' }}
                />
              </div>
              <div className="dc-modal__foot">
                <Button size="large" variant="primary" className="dc-submit" data-target="submit">
                  Submit
                </Button>
              </div>
            </div>
          </>
        )

        if (compact) {
          return (
            <>
              <Phone frame="android" width={358} time="12:00" className="dc-phone" dark>
                <DroidBody s={s} />
              </Phone>
              {captcha}
            </>
          )
        }

        return (
          <>
            <Window
              className="dc-win"
              sidebar={<Sidebar />}
              sidebarWidth={188}
              lead={<ChannelLead name="book-my-slot" topic="T3 scrims · doors at 12:00" />}
            >
              <ChatBody s={s} />
            </Window>
            {captcha}
          </>
        )
      }}
    </Stage>
  )
}
