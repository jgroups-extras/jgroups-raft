'use strict'

// Shows each [ditaa, <name>, <format>] block as the image Maven rendered for it.
// Maven (asciidoctor-diagram) draws the diagrams, and the Antora Collector extension adds the files to the images of each version.
// This extension renders nothing itself.
module.exports.register = function (registry) {
  registry.block('ditaa', function () {
    this.onContext(['listing', 'literal'])
    this.positionalAttributes(['target', 'format'])
    this.process((parent, reader, attrs) => {
      const name = attrs.target
      if (!name) {
        throw new Error('A ditaa diagram needs a name, as in [ditaa, <name>, svg], to find its rendered image')
      }
      const format = attrs.format || 'png'
      return this.createImageBlock(parent, { target: `${name}.${format}`, alt: name })
    })
  })
}
