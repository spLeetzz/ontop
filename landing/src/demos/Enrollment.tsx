import { Gift, Plus } from 'lucide-react'
import { Avatar, Check, Row, Stage, Window } from '../../kit'
import { BotMark, BotMeta, ChannelLead } from './parts'

const PLAYERS = [
  { name: 'Aarav', ign: 'VLT·Aarav' },
  { name: 'Kabir', ign: 'VLT·Kabir' },
  { name: 'Reyansh', ign: 'VLT·Rey' },
  { name: 'Ishaan', ign: 'VLT·Ishaan' },
]

export function Enrollment() {
  return (
    <Stage width={560} height={400} theme="dark" className="dsc enroll">
      {() => (
        <Window
          className="dc-win"
          lead={<ChannelLead name="team-enrollment" topic="one squad, four IGNs" />}
        >
        <div className="dc-chat">
          <div className="dc-msg">
            <BotMark size={32} />
            <div className="dc-msg__main">
              <BotMeta time="Today at 11:58" />
              <div className="dc-embed">
                <div className="dc-embed__head">
                  <div className="dc-embed__title">Team Enrollment</div>
                  <div className="dc-embed__desc">
                    <strong>Velocity</strong> is enrolled. Four players carry the Verified role.
                  </div>
                </div>
                <div className="dc-roster">
                  {PLAYERS.map((p) => (
                    <Row
                      key={p.name}
                      lead={<Avatar name={p.name} size={22} />}
                      title={
                        <span className="dc-player">
                          {p.name}
                          <span className="dc-ign">{p.ign}</span>
                        </span>
                      }
                      meta={<Check on size={14} />}
                      pad={6}
                    />
                  ))}
                </div>
                <div className="dc-embed__foot">4 / 4 verified · team saved</div>
              </div>
            </div>
          </div>

          <div className="dc-msg">
            <Avatar name="Aarav" size={32} />
            <div className="dc-msg__main">
              <div className="dc-meta">
                <span className="dc-meta__name">Aarav</span>
                <span className="dc-meta__time">Today at 11:59</span>
              </div>
              <p className="dc-line">Roster locked. See you at noon.</p>
            </div>
          </div>

          <div className="dc-composer">
            <span className="dc-composer__plus">
              <Plus size={13} strokeWidth={2.6} aria-hidden />
            </span>
            <span className="dc-composer__ph">Message #team-enrollment</span>
            <Gift size={15} strokeWidth={2} aria-hidden />
          </div>
          </div>
        </Window>
      )}
    </Stage>
  )
}
