/** An entry whose job a wake or a look-ahead check found gone: removed by the sequence that was seen. */
export interface GoneEntry {
  readonly holder: string;
  readonly seq: string;
}
