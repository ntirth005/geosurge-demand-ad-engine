import React from 'react';
import { getStatusTone, humanizeCode } from '../lib/geosurgeLogic.ts';

const TONE_CLASS: Record<'ok' | 'warn' | 'danger' | 'info' | 'muted', string> = {
  ok: 'text-ok',
  warn: 'text-warn',
  danger: 'text-danger',
  info: 'text-accent',
  muted: 'text-ink-muted',
};

interface StatusTextProps {
  value: string | null | undefined;
  label?: string;
  className?: string;
}

export const StatusText: React.FC<StatusTextProps> = ({ value, label, className = '' }) => {
  const tone = getStatusTone(value);
  return (
    <span className={`font-mono text-xs font-semibold whitespace-nowrap ${TONE_CLASS[tone]} ${className}`}>
      {label ?? humanizeCode(value)}
    </span>
  );
};
