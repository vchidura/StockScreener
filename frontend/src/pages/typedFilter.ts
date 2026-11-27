import { useState } from 'react'

/* A filter box typed into (Nov 27, user: "as soon as I enter a character it doesn't allow another").
   The portal shell remounts a page whenever its URL query changes (PortalViewBoundary), so a box that wrote each
   keystroke to the URL lost focus after one character. The typed text is held here instead: in component state for
   the keystrokes, and in this module so it survives the remount that any other control's URL change causes.
   A `q` already in the URL (an old link) is the starting value. */
const held = new Map<string, string>()

export function useTypedFilter(scope: string, fromUrl = ''): [string, (value: string) => void] {
  const [value, setValue] = useState(() => held.get(scope) ?? fromUrl)
  return [value, next => { held.set(scope, next); setValue(next) }]
}
