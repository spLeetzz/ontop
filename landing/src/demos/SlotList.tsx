import { Stage, Window } from '../../kit'
import { ChannelLead } from './parts'

const TEAMS = [
  'Velocity',
  'Nova',
  'Rogue',
  'Titan',
  'Ghost',
  'Zephyr',
  'Aether',
  'Meridian',
  'Blitz',
  'Samurai',
  'Falcon',
  'Vortex',
  'Hazard',
  'Kodiak',
  'Onyx',
  'Pulse',
  'Raven',
  'Sable',
]

const SLOTS = [
  ['01', 'EMPTY'],
  ['02', 'EMPTY'],
  ...TEAMS.map((team, i) => [String(i + 3).padStart(2, '0'), team]),
]

export function SlotList() {
  return (
    <Stage width={560} height={400} theme="dark" className="dsc slots">
      {() => (
        <Window className="dc-win" lead={<ChannelLead name="t3-idp-1" topic="Group 1 · 3:00 PM" />}>
          <div className="dc-chat dc-chat--slots">
          <div className="dc-slots">
            <div className="dc-slots__head">
              <span className="dc-embed__title">GROUP 1 SLOTS LIST:</span>
              <span className="dc-sched">3:00 Rondo · 3:40 Erangel · 4:20 Miramar</span>
            </div>
            <div className="dc-code">
              <span className="dc-code__lang">txt</span>
              {SLOTS.map(([n, team]) => (
                <div key={n} className="dc-slot" data-empty={team === 'EMPTY' || undefined}>
                  <span className="dc-slot__n">{n}.</span>
                  <span>{team}</span>
                </div>
              ))}
            </div>
          </div>
          </div>
        </Window>
      )}
    </Stage>
  )
}
