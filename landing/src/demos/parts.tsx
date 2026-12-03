import { ChevronDown, Crosshair, Hash, Headphones, Lock, Mic, Settings } from 'lucide-react'

/** The bot's own tile in the chat: a solid teal disc with its mark. */
export function BotMark({ size = 40 }: { size?: number }) {
  return (
    <span className="dc-botmark" style={{ width: size, height: size }}>
      <Crosshair size={Math.round(size * 0.48)} strokeWidth={2} aria-hidden />
    </span>
  )
}

export function BotMeta({ time, compact }: { time: string; compact?: boolean }) {
  return (
    <div className="dc-meta">
      <span className="dc-meta__name">Ontop</span>
      <span className="dc-tag">BOT</span>
      {!compact && <span className="dc-meta__time">{time}</span>}
    </div>
  )
}

export function ChannelLead({ name, topic }: { name: string; topic?: string }) {
  return (
    <span className="dc-head">
      <Hash size={16} strokeWidth={2.2} className="dc-head__hash" aria-hidden />
      <span className="dc-head__name">{name}</span>
      {topic && (
        <>
          <span className="dc-head__rule" aria-hidden />
          <span className="dc-head__topic">{topic}</span>
        </>
      )}
    </span>
  )
}

const CHANNELS = [
  { name: 'book-my-slot' },
  { name: 't3-idp-1' },
  { name: 'results' },
  { name: 'how-to-play' },
  { name: 'faq' },
  { name: 'updates' },
  { name: 'mod-log', lock: true },
]

export function Sidebar({ active = 'book-my-slot' }: { active?: string }) {
  return (
    <nav className="dc-side" aria-label="Channels">
      <div className="dc-server">
        <span className="dc-server__name">Trident</span>
        <span className="dc-server__sub">BGMI</span>
        <ChevronDown size={13} strokeWidth={2.4} aria-hidden />
      </div>
      <div className="dc-cat">Scrims</div>
      {CHANNELS.slice(0, 6).map((c) => (
        <div key={c.name} className="dc-ch" data-active={c.name === active || undefined}>
          <Hash size={15} strokeWidth={2} aria-hidden />
          <span>{c.name}</span>
        </div>
      ))}
      <div className="dc-cat">Staff</div>
      <div className="dc-ch">
        <Lock size={13} strokeWidth={2.2} aria-hidden />
        <span>mod-log</span>
      </div>
      <div className="dc-ch">
        <Lock size={13} strokeWidth={2.2} aria-hidden />
        <span>results-sheet</span>
      </div>
      <div className="dc-me">
        <span className="dc-me__avatar">A</span>
        <span className="dc-me__id">
          <span className="dc-me__name">Aarav</span>
          <span className="dc-me__tag">IGL · Velocity</span>
        </span>
        <span className="dc-me__icons">
          <Mic size={13} strokeWidth={2} aria-hidden />
          <Headphones size={13} strokeWidth={2} aria-hidden />
          <Settings size={13} strokeWidth={2} aria-hidden />
        </span>
      </div>
    </nav>
  )
}
