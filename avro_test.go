package avro_test

import "github.com/iqhive/avro/v2"

func ConfigTeardown() {
	// Reset the caches
	avro.DefaultConfig = avro.Config{}.Freeze()
	avro.DefaultSchemaCache = &avro.SchemaCache{}
}
