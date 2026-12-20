package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;

/**
 * Stores connections between component instances in a model.
 *
 * <p>Each row connects one output port of a source component instance
 * to one input port of a target component instance. Port keys should match
 * the corresponding fields exposed by the component definitions.
 *
 * @see ModelComponentSchema
 * @see ComponentSchema
 */
public class ModelConnectionSchema extends SimpleAbstractSchema {

    public ModelConnectionSchema() {
        super("model_connection", ModelConnectionField.class);
    }

    /** Fields identifying the source and target endpoints of a connection. */
    public enum ModelConnectionField implements TableField {
        SOURCE_MODEL_COMPONENT_ID("source_model_component_id", Long.class),
        SOURCE_OUTPUT_KEY("source_output_key", String.class),
        TARGET_MODEL_COMPONENT_ID("target_model_component_id", Long.class),
        TARGET_INPUT_KEY("target_input_key", String.class);

        private final String columnName;
        private final Class<?> javaType;

        ModelConnectionField(String columnName, Class<?> javaType) {
            this.columnName = columnName;
            this.javaType = javaType;
        }

        @Override
        public String columnName() {
            return columnName;
        }

        @Override
        public Class<?> javaType() {
            return javaType;
        }
    }

    @Override
    protected List<TableField> primaryKey() {
        return List.of(
            ModelConnectionField.SOURCE_MODEL_COMPONENT_ID,
            ModelConnectionField.SOURCE_OUTPUT_KEY,
            ModelConnectionField.TARGET_MODEL_COMPONENT_ID,
            ModelConnectionField.TARGET_INPUT_KEY
        );
    }

    @Override
    protected List<ForeignKey> foreignKeys() {
        return List.of(
            new ForeignKey(
                ModelConnectionField.SOURCE_MODEL_COMPONENT_ID,
                "model_component",
                ModelComponentSchema.ModelComponentField.MODEL_COMPONENT_ID
            ),
            new ForeignKey(
                ModelConnectionField.TARGET_MODEL_COMPONENT_ID,
                "model_component",
                ModelComponentSchema.ModelComponentField.MODEL_COMPONENT_ID
            )
        );
    }
}