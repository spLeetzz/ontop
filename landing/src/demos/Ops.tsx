import { Prompt, Stage, Window } from '../../kit'

export function Ops() {
  return (
    <Stage width={560} height={280} theme="dark" className="dsc ops">
      {() => (
        <Window chrome="terminal" title="ontop — zsh" className="dc-term">
          <Prompt path="/root/ontop">systemctl is-active ontop-bot</Prompt>
          <div className="ok">active</div>
          <Prompt path="/root/ontop">ontop-watchdog</Prompt>
          <div>healthy · gateway up · 0 interventions</div>
          <Prompt path="/root/ontop">ontop-update</Prompt>
          <div className="ok">main 8e21e1d · restarted · healthy</div>
          <Prompt path="/root/ontop">git log -1 --oneline</Prompt>
          <div className="dim">8e21e1d T3 lobbies: 20 teams per lobby, 60 slots</div>
        </Window>
      )}
    </Stage>
  )
}
