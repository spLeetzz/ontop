import { Badge, Stage, Window } from '../../kit'
import { BotMark, BotMeta, ChannelLead } from './parts'

const TABLE = [
  { team: 'Velocity', m1: 18, m2: 22, m3: 15, pts: 55 },
  { team: 'Nova', m1: 14, m2: 19, m3: 20, pts: 53 },
  { team: 'Rogue', m1: 20, m2: 11, m3: 18, pts: 49 },
  { team: 'Titan', m1: 12, m2: 16, m3: 14, pts: 42 },
  { team: 'Ghost', m1: 9, m2: 13, m3: 17, pts: 39 },
  { team: 'Aether', m1: 15, m2: 8, m3: 12, pts: 35 },
]

export function Results() {
  return (
    <Stage width={560} height={400} theme="dark" className="dsc results">
      {() => (
        <Window className="dc-win" lead={<ChannelLead name="results" topic="Group B · week 32" />}>
          <div className="dc-chat">
          <div className="dc-msg">
            <BotMark size={32} />
            <div className="dc-msg__main">
              <BotMeta time="Today at 20:42" />
              <div className="dc-embed">
                <div className="dc-rs__head">
                  <div>
                    <div className="dc-embed__title">Group B · Final</div>
                    <div className="dc-rs__sub">Week 32 · 3 matches</div>
                  </div>
                  <Badge tone="success">Final</Badge>
                </div>
                <div className="dc-table">
                  <div className="dc-tr dc-tr--head">
                    <span>#</span>
                    <span>Team</span>
                    <span>M1</span>
                    <span>M2</span>
                    <span>M3</span>
                    <span className="dc-right">Pts</span>
                  </div>
                  {TABLE.map((r, i) => (
                    <div key={r.team} className="dc-tr" data-top={i === 0 || undefined}>
                      <span className="dc-rank">{i + 1}</span>
                      <span className="dc-team">{r.team}</span>
                      <span className="dc-num">{r.m1}</span>
                      <span className="dc-num">{r.m2}</span>
                      <span className="dc-num">{r.m3}</span>
                      <span className="dc-num dc-pts">{r.pts}</span>
                    </div>
                  ))}
                </div>
                <div className="dc-rs__foot">
                  <span>Top team advances to Amateur.</span>
                  <span>Sheet updated · #results</span>
                </div>
                <div className="dc-reactions" aria-label="Reactions">
                  <span className="dc-reaction">🔥 6</span>
                  <span className="dc-reaction">👏 3</span>
                </div>
              </div>
            </div>
          </div>
          </div>
        </Window>
      )}
    </Stage>
  )
}
