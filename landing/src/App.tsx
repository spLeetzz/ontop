import { BookSlot } from './demos/BookSlot'
import { Enrollment } from './demos/Enrollment'
import { Ops } from './demos/Ops'
import { Results } from './demos/Results'
import { SlotList } from './demos/SlotList'

const NAV = [
  { href: '#enrollment', label: 'Enrollment' },
  { href: '#slots', label: 'Slots' },
  { href: '#results', label: 'Results' },
  { href: '#ops', label: 'Ops' },
]

const LEDGER = [
  { value: '60', label: 'slots, 20 a lobby' },
  { value: '3', label: 'groups, 3 / 7 / 9 PM' },
  { value: '12:00', label: 'IST, doors open' },
  { value: '3', label: 'maps: Rondo, Erangel, Miramar' },
]

function ArrowDown() {
  return (
    <svg width="12" height="12" viewBox="0 0 12 12" fill="none" aria-hidden>
      <path d="M6 1v10M2.5 7.5 6 11l3.5-3.5" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  )
}

function ArrowUpRight() {
  return (
    <svg width="11" height="11" viewBox="0 0 12 12" fill="none" aria-hidden>
      <path d="M3 9 9 3M4 3h5v5" stroke="currentColor" strokeWidth="1.3" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  )
}

function Mark() {
  return (
    <span className="wordmark">
      ontop<span className="wordmark__dot" aria-hidden />
    </span>
  )
}

export function App() {
  return (
    <div className="page">
      <a className="skip" href="#main">
        Skip to content
      </a>

      <header className="site-head">
        <div className="wrap site-head__row">
          <a className="site-head__brand" href="#top" aria-label="ontop, back to top">
            <Mark />
          </a>
          <nav className="site-nav" aria-label="Sections">
            {NAV.map((n) => (
              <a key={n.href} href={n.href}>
                {n.label}
              </a>
            ))}
          </nav>
          <p className="site-head__meta">
            <span className="pulse" aria-hidden />
            Trident BGMI · T3
          </p>
        </div>
      </header>

      <main id="main">
        <section className="hero wrap" id="top">
          <div className="hero__copy">
            <p className="eyebrow">Discord bot for Trident&apos;s daily scrims</p>
            <h1>
              The 12 PM rush, <em>handled.</em>
            </h1>
            <p className="lede">
              Sixty T3 slots open at once, five days a week. Ontop takes the bookings, clears the captcha, assigns the
              lobby and posts the list — before the first team can refresh.
            </p>
            <div className="hero__acts">
              <a className="button button--solid" href="#slots">
                See a booking <ArrowDown />
              </a>
              <a className="button button--quiet" href="#ops">
                How it runs
              </a>
            </div>
          </div>

          <div className="hero__demo">
            <div className="hero__frame" id="hero-demo">
              <BookSlot />
            </div>
            <div className="demo-caption">
              <span>BookMySlot · Group B → Lobby 1</span>
              <span className="demo-caption__loop">Looped demo</span>
            </div>
          </div>
        </section>

        <section className="ledger" aria-label="Scrim numbers">
          <div className="wrap ledger__grid">
            <div className="ledger__lead">
              <p className="kicker">By the numbers</p>
              <p className="ledger__line">One bot, three lobbies, every match day.</p>
            </div>
            {LEDGER.map((item) => (
              <div className="ledger__item" key={item.label}>
                <b>{item.value}</b>
                <span>{item.label}</span>
              </div>
            ))}
          </div>
        </section>

        <section className="chapter wrap" id="enrollment">
          <div className="chapter__copy">
            <p className="chapter__no">01 / Enrollment</p>
            <h2>
              A roster that <em>checks itself.</em>
            </h2>
            <p>
              Enrollment is one pass in #team-enrollment. The IGL names the team, lists four IGNs and mentions every
              player. Ontop checks each one for the Verified role before anything is written down.
            </p>
            <p>No verified squad, no roster — and no roster, no slot at noon.</p>
            <dl className="specs">
              <div>
                <dt>Gate</dt>
                <dd>Four players with the Verified role</dd>
              </div>
              <div>
                <dt>Saved</dt>
                <dd>Team name, four IGNs, Discord IDs</dd>
              </div>
              <div>
                <dt>Later</dt>
                <dd>Update or delete the roster from the same channel</dd>
              </div>
            </dl>
          </div>
          <figure className="chapter__shot" id="enroll-demo">
            <Enrollment />
            <figcaption>
              <span>Team Enrollment</span>
              <span>4 / 4 verified · saved</span>
            </figcaption>
          </figure>
        </section>

        <section className="chapter chapter--flip wrap" id="slots">
          <figure className="chapter__shot" id="slots-demo">
            <SlotList />
            <figcaption>
              <span>#t3-idp-1</span>
              <span>Group 1 · 20 teams · 3 maps</span>
            </figcaption>
          </figure>
          <div className="chapter__copy">
            <p className="chapter__no">02 / Slot booking</p>
            <h2>
              Sixty slots, <em>first come.</em>
            </h2>
            <p>
              At noon the group buttons go live in #book-my-slot. Pick a group, clear a three-field captcha, and the
              first open lobby in that group is yours. One modal, one ephemeral confirmation, no DM queue.
            </p>
            <p>
              Group A takes Lobby 1 at 3 PM, B takes Lobby 2 at 7 PM, C takes Lobby 3 at 9 PM. Twenty teams each. A
              missed captcha is the second the next team needs.
            </p>
            <dl className="specs">
              <div>
                <dt>Opens</dt>
                <dd>12:00 IST, Tuesday to Saturday</dd>
              </div>
              <div>
                <dt>Captcha</dt>
                <dd>One phrase, two sums, one attempt</dd>
              </div>
              <div>
                <dt>Confirm</dt>
                <dd>Ephemeral — only the booking team sees it</dd>
              </div>
            </dl>
          </div>
        </section>

        <section className="chapter wrap" id="results">
          <div className="chapter__copy">
            <p className="chapter__no">03 / Results</p>
            <h2>
              The table <em>writes itself.</em>
            </h2>
            <p>
              After the last map, Ontop posts the day&apos;s points in #results: three matches, every team, the lobby
              winner promoted out of T3. The sheet behind the table carries the seeding into next week.
            </p>
            <p>No one retypes a scoreboard at midnight.</p>
            <dl className="specs">
              <div>
                <dt>Scored</dt>
                <dd>Placement and kills, match by match</dd>
              </div>
              <div>
                <dt>Posted</dt>
                <dd>One points table per group, after match three</dd>
              </div>
              <div>
                <dt>Kept</dt>
                <dd>Google Sheets, read back by the bot</dd>
              </div>
            </dl>
          </div>
          <figure className="chapter__shot" id="results-demo">
            <Results />
            <figcaption>
              <span>#results</span>
              <span>Group B · final · week 32</span>
            </figcaption>
          </figure>
        </section>

        <section className="chapter wrap" id="ops">
          <div className="chapter__copy">
            <p className="chapter__no">04 / Operations</p>
            <h2>
              It stays up <em>on its own.</em>
            </h2>
            <p>
              The bot is a systemd service on a small VPS. Restart=always handles a crash. A watchdog checks the
              gateway every five minutes and restarts it when it goes quiet. An updater pulls main and restarts only
              when there is something new.
            </p>
            <p>Both jobs report to #ontop-ops. When nothing is wrong, the channel stays quiet.</p>
            <dl className="specs">
              <div>
                <dt>Service</dt>
                <dd>systemd · Restart=always · no boot rate limit</dd>
              </div>
              <div>
                <dt>Watchdog</dt>
                <dd>Every five minutes, with a log at /var/log</dd>
              </div>
              <div>
                <dt>Clock</dt>
                <dd>Pinned to Asia/Kolkata — it refuses to start otherwise</dd>
              </div>
            </dl>
          </div>
          <figure className="chapter__shot chapter__shot--term" id="ops-demo">
            <Ops />
            <figcaption>
              <span>your server</span>
              <span>watchdog + auto-update</span>
            </figcaption>
          </figure>
        </section>

        <section className="closing wrap">
          <p className="kicker">Match day, 11:59 AM</p>
          <h2>
            Doors open at noon.
            <br />
            <em>The bot is already there.</em>
          </h2>
          <p className="closing__sub">
            One Discord bot for Trident&apos;s T3 scrims. Built to be boring when sixty teams arrive at once.
          </p>
          <a className="button button--quiet closing__top" href="#top">
            Back to the top <ArrowUpRight />
          </a>
        </section>
      </main>

      <footer className="site-foot">
        <div className="wrap site-foot__row">
          <div className="site-foot__brand">
            <Mark />
            <span>Scrim ops for Trident BGMI.</span>
          </div>
          <div className="site-foot__links">
            <a href="https://tridentgaming.in/" target="_blank" rel="noreferrer">
              Trident Gaming <ArrowUpRight />
            </a>
            <span>3 / 7 / 9 PM IST</span>
          </div>
        </div>
      </footer>
    </div>
  )
}
