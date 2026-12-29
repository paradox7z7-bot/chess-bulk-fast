// hashFen — djb2-xor of the FULL FEN string, seed 5381, 32-bit unsigned.
// VERIFIED against live D1 data (pairs hash<->fen) on 2026-12-29.
// This MUST stay identical to functions/api/book.js on the server, otherwise
// positions we insert will never be found by the live API lookup.
export function hashFen(fen) {
  let h = 5381;
  for (let i = 0; i < fen.length; i++) {
    h = (((h << 5) + h) ^ fen.charCodeAt(i)) >>> 0;
  }
  return h >>> 0;
}
