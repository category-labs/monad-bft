/-
Executable model: a line-based JSON server over the contract definitions in `QuasiSpec.Defs.*`.
One request object per stdin line, one response object per stdout line. Requests carry `"op"`;
a response is `{"ok": ...}` or `{"err": "..."}`. Bytes and digests are lowercase hex strings;
a digest is 32 bytes (`List UInt8`) and the hash is `Quasi.toyHash`.
Layout selection: `"kind"` is `"striped"` or `"cohort"`, with `"n"` and `"m"`.
-/
import Lean.Data.Json
import QuasiSpec.Defs.Quasi

open Lean Quasi

abbrev Dg := List UInt8

def hexDigit (n : Nat) : Char := if n < 10 then Char.ofNat (48 + n) else Char.ofNat (87 + n)

def toHex (bs : List UInt8) : String :=
  String.ofList (bs.flatMap fun b => [hexDigit (b.toNat / 16), hexDigit (b.toNat % 16)])

def hexVal (c : Char) : Option Nat :=
  if '0' ≤ c ∧ c ≤ '9' then some (c.toNat - 48)
  else if 'a' ≤ c ∧ c ≤ 'f' then some (c.toNat - 87)
  else none

def fromHexAux : List Char → Except String (List UInt8)
  | [] => pure []
  | a :: b :: rest =>
      match hexVal a, hexVal b with
      | some x, some y => do
          let tl ← fromHexAux rest
          pure (UInt8.ofNat (16 * x + y) :: tl)
      | _, _ => throw "bad hex digit"
  | [_] => throw "odd-length hex"

def fromHex (s : String) : Except String (List UInt8) := fromHexAux s.toList

def field (j : Json) (k : String) : Except String Json := j.getObjVal? k

def getNat (j : Json) (k : String) : Except String Nat := do (← field j k).getNat?

def getStr (j : Json) (k : String) : Except String String := do (← field j k).getStr?

def getHex (j : Json) (k : String) : Except String (List UInt8) := do fromHex (← getStr j k)

def hexArr (j : Json) : Except String (List Dg) := do
  (← j.getArr?).toList.mapM fun x => do fromHex (← x.getStr?)

def getHexList (j : Json) (k : String) : Except String (List Dg) := do hexArr (← field j k)

def getNatList (j : Json) (k : String) : Except String (List Nat) := do
  (← (← field j k).getArr?).toList.mapM fun x => x.getNat?

def getHexLists (j : Json) (k : String) : Except String (List (List Dg)) := do
  (← (← field j k).getArr?).toList.mapM hexArr

def getShares (j : Json) (k : String) : Except String (List (QShare Dg)) := do
  (← (← field j k).getArr?).toList.mapM fun s => do
    pure (⟨← getNat s "party", ← getHexList s "sig"⟩ : QShare Dg)

def shareJson (s : QShare Dg) : Json :=
  Json.mkObj [("party", toJson s.party), ("sig", Json.arr (s.sig.toArray.map (Json.str ∘ toHex)))]

def hexListJson (l : List Dg) : Json := Json.arr (l.toArray.map (Json.str ∘ toHex))

def natBytes (l : List Nat) : List UInt8 := l.map UInt8.ofNat

def gfMsg (msg : List UInt8) : List GF256 := msg.map fun b => GF256.ofNat b.toNat

def gfBytes (l : List GF256) : List UInt8 := l.map fun g => UInt8.ofNat g.val.val

def getLayout (j : Json) : Except String (Option Layout) := do
  let n ← getNat j "n"
  let m ← getNat j "m"
  match ← getStr j "kind" with
  | "striped" => pure (striped n m)
  | "cohort" => pure (cohort n m)
  | k => throw s!"unknown kind {k}"

/-- Optional `"parties"` restricts which parties are reported; the default is `0 .. n-1`. -/
def getParties (j : Json) (L : Layout) : Except String (List Nat) :=
  match j.getObjVal? "parties" with
  | .ok _ => getNatList j "parties"
  | .error _ => pure (List.range L.n)

/-- Key lookup by party; a missing key is the empty key, which never verifies. -/
def pksOf (pks : List (List Dg)) (i : Nat) : List Dg := pks.getD i []

def layoutJson (isCohort : Bool) (parties : List Nat) (L : Layout) : Json :=
  Json.mkObj [
    ("n", toJson L.n), ("m", toJson L.m), ("f", toJson L.f), ("d", toJson L.d),
    ("k", if isCohort then toJson (cohortK L.n L.m) else Json.null),
    ("blocks", Json.arr (L.blocks.toArray.map fun b => toJson [b.off, b.k, b.len, b.base])),
    ("coords", Json.arr (parties.toArray.map fun i => toJson (L.coords i)))]

def withLayout (j : Json) (body : Layout → Except String Json) : Except String Json := do
  match ← getLayout j with
  | none => pure Json.null
  | some L => body L

def handle (j : Json) : Except String Json := do
  match ← getStr j "op" with
  | "gf_tables" =>
      let grid := (List.range 256).flatMap fun a => (List.range 256).map fun b => (a, b)
      let add := grid.map fun p => UInt8.ofNat (GF256.ofNat p.1 + GF256.ofNat p.2).val.val
      let mul := grid.map fun p => UInt8.ofNat (GF256.ofNat p.1 * GF256.ofNat p.2).val.val
      pure (Json.mkObj [("add", Json.str (toHex add)), ("mul", Json.str (toHex mul))])
  | "encode" =>
      let msg ← getHex j "msg"
      let len ← getNat j "len"
      pure (Json.str (toHex (gfBytes (encode (points len) (gfMsg msg)))))
  | "layout" =>
      let isCohort := (← getStr j "kind") == "cohort"
      withLayout j fun L => do pure (layoutJson isCohort (← getParties j L) L)
  | "word" =>
      let msg ← getHex j "msg"
      withLayout j fun L => do
        let parties ← getParties j L
        pure (Json.mkObj [
          ("stmt", Json.str (toHex (gfBytes (encodeStatement L (gfMsg msg))))),
          ("words", Json.arr (parties.toArray.map fun i =>
            Json.str (toHex (natBytes (word L (gfMsg msg) i)))))])
  | "qots_pk" =>
      let key : KeyId := ⟨← getNat j "party", ← getNat j "ctx"⟩
      let sk ← getHexList j "sk"
      -- The Rust API rejects an empty key (`sk.length = d + 1` with `d ≥ 0`).
      pure (if sk.isEmpty then Json.null else hexListJson (qotsPk toyHash key sk))
  | "qots_sign" =>
      let key : KeyId := ⟨← getNat j "party", ← getNat j "ctx"⟩
      let w := (← getHex j "word").map UInt8.toNat
      let sk ← getHexList j "sk"
      pure (if sk.length = w.length + 1 then hexListJson (qotsSign toyHash key sk w) else Json.null)
  | "qots_verify" =>
      let key : KeyId := ⟨← getNat j "party", ← getNat j "ctx"⟩
      let w := (← getHex j "word").map UInt8.toNat
      pure (Json.bool (qotsVerify toyHash key (← getHexList j "pk") w (← getHexList j "sig")))
  | "qshare_verify" =>
      let ctx ← getNat j "ctx"
      let msg ← getHex j "msg"
      let pk ← getHexList j "pk"
      let share : QShare Dg := ⟨← getNat j "party", ← getHexList j "sig"⟩
      withLayout j fun L => pure
        (Json.bool (qShareVerify toyHash ctx L (fun _ => pk) (gfMsg msg) share))
  | "qcombine" =>
      let ctx ← getNat j "ctx"
      let msg ← getHex j "msg"
      let pks ← getHexLists j "pks"
      let shares ← getShares j "shares"
      withLayout j fun L => pure (match qCombine toyHash ctx L (pksOf pks) (gfMsg msg) shares with
        | none => Json.null
        | some kept => Json.arr (kept.toArray.map shareJson))
  | "qverify" =>
      let ctx ← getNat j "ctx"
      let msg ← getHex j "msg"
      let pks ← getHexLists j "pks"
      let att ← getShares j "att"
      withLayout j fun L => pure
        (Json.bool (qVerify toyHash ctx L (pksOf pks) (gfMsg msg) att))
  | "attest" =>
      let ctx ← getNat j "ctx"
      let msg ← getHex j "msg"
      let sks ← getHexLists j "sks"
      let parties ← getNatList j "parties"
      withLayout j fun L =>
        -- The Rust API rejects a signing key of the wrong length; the whole request is null then.
        if parties.all (fun i => (sks.getD i []).length == (word L (gfMsg msg) i).length + 1) then
          let shares := parties.map fun i => qShareSign toyHash ctx L (sks.getD i []) i (gfMsg msg)
          -- Keys of the signers only, computed once; every share and attestation party is a signer.
          let table := parties.eraseDups.map fun i => (i, qotsPk toyHash ⟨i, ctx⟩ (sks.getD i []))
          let pks := fun i => ((table.find? fun p => p.1 == i).map Prod.snd).getD []
          match qCombine toyHash ctx L pks (gfMsg msg) shares with
          | none => pure (Json.mkObj [("combined", Json.null), ("verified", Json.null)])
          | some kept => pure (Json.mkObj [
              ("combined", Json.arr (kept.toArray.map shareJson)),
              ("verified", Json.bool (qVerify toyHash ctx L pks (gfMsg msg) kept))])
        else pure Json.null
  | op => throw s!"unknown op {op}"

partial def loop (stdin stdout : IO.FS.Stream) : IO Unit := do
  let line ← stdin.getLine
  if line.isEmpty then return
  let line := line.trimAscii.toString
  if line.isEmpty then
    loop stdin stdout
  else
    let resp :=
      match Json.parse line >>= handle with
      | .ok r => Json.mkObj [("ok", r)]
      | .error e => Json.mkObj [("err", Json.str e)]
    stdout.putStrLn resp.compress
    stdout.flush
    loop stdin stdout

def main : IO Unit := do
  loop (← IO.getStdin) (← IO.getStdout)
