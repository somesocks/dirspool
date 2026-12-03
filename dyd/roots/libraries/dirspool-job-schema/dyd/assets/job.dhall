let Grammar = ./dhall-codegen/grammar.dhall

let s = Grammar.Schema

let text = s.text.from s.text.props::{=} s.text.meta::{=}

let integer =
      s.number.from
        s.number.props::{ variant = s.number.variants.integer }
        s.number.meta::{=}

let list = \(values : s.type) -> s.list.from { values } s.list.meta::{=}

let dictionary =
      \(values : s.type) ->
        s.map.from
          s.map.props::{ keys = text, values, variant = s.map.variants.record }
          s.map.meta::{=}

let named = \(to : Text) -> s.reference.from { to } s.reference.meta::{=}

let root =
      \(name : Text) -> \(schema : s.type) ->
        s.root.from schema s.root.meta::{ name }

let Quantity =
      root "Quantity"
        (s.oneOf.from { options = [ integer, text ] } s.oneOf.meta::{=})

let Resources =
      root "Resources"
        ( s.record.from
            s.record.props::{ optional = toMap { cpu = integer, memory = named "Quantity" } }
            s.record.meta::{=}
        )

let Limits =
      root "Limits"
        ( s.record.from
            s.record.props::{
            , optional = toMap { concurrency = integer, cpu = integer, memory = named "Quantity" }
            }
            s.record.meta::{=}
        )

let SelectorValue =
      root "SelectorValue"
        (s.oneOf.from { options = [ text, list text ] } s.oneOf.meta::{=})

let selectors = list (dictionary (named "SelectorValue"))

let Matrix =
      root "Matrix"
        ( s.record.from
            s.record.props::{
            , required = toMap { dimensions = dictionary (list text) }
            , optional = toMap { include = selectors, exclude = selectors }
            }
            s.record.meta::{=}
        )

let Job =
      root "Job"
        ( s.record.from
            s.record.props::{
            , required = toMap { command = list text }
            , optional = toMap
                { resources = named "Resources"
                , limits = named "Limits"
                , env = dictionary text
                , retries = integer
                , retry_delay = named "Quantity"
                , timeout = named "Quantity"
                , matrix = named "Matrix"
                }
            }
            s.record.meta::{=}
        )

in  Grammar.Document::{ schemas = [ Quantity, Resources, Limits, SelectorValue, Matrix, Job ] }
