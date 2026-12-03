let codec = ./dhall-codegen/codec-golang-json/package.dhall

in  codec.render codec.options::{ package = Some "jobschema" } ./job.dhall
