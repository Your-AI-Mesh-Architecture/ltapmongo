package io.peer.ltap.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper

/** YAML → JSON bridge for pipeline configs.
  *
  * Kubernetes ConfigMaps are naturally authored in YAML, so `PIPELINES_CONFIG` may point at a
  * `.yaml`/`.yml` file; the text is converted here and then handed to the JSON parser
  * ([[PipelineConfig.parseTopology]]) unchanged — type-hint dispatch, the ordered `schema`
  * object (Jackson keeps YAML mapping order in `LinkedHashMap`-backed nodes), everything works
  * exactly as with JSON.
  */
object YamlConfig {

  private val yamlMapper = new YAMLMapper()
  private val jsonMapper = new ObjectMapper()

  /** Convert YAML text to the equivalent JSON text. */
  def toJsonText(yaml: String): String =
    jsonMapper.writeValueAsString(yamlMapper.readTree(yaml))
}
