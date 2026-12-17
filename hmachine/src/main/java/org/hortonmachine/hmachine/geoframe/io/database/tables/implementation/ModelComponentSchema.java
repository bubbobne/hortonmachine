package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;

/**
 * Defines the computational components composing a hydrological model.
 *
 * <p>Each record represents a specific instance of a computational
 * component within a model.
 *
 * <p>A model can contain multiple components, and the same component
 * can be instantiated multiple times within the same model or reused
 * across different models.
 *
 * <p>Each component instance is identified by a unique name within
 * the model and can have its own parameter values, initial conditions
 * and connections to other component instances.
 *
 * <p>This table defines the composition of the model, while the
 * connections between component instances are defined separately
 * in the model_connection table.
 *
 * @see ModelSchema
 * @see ComponentSchema
 * @see ModelConnectionSchema
 */
public class ModelComponentSchema extends SimpleAbstractSchema {

    public ModelComponentSchema() {
        super("model_component", ModelComponentField.class);
    }

    public enum ModelComponentField implements TableField {

        MODEL_COMPONENT_ID("model_component_id", Long.class), //
        MODEL_ID("model_id", Long.class), //
        COMPONENT_ID("component_id", Long.class), //
        INSTANCE_NAME("instance_name", String.class), //
        DESCRIPTION("description", String.class) //
        ;

        private final String columnName;
        private final Class<?> javaType;

        ModelComponentField(String columnName, Class<?> javaType) {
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
        return List.of(ModelComponentField.MODEL_COMPONENT_ID);
    }

    @Override
    protected List<ForeignKey> foreignKeys() {
        return List.of(
            new ForeignKey(
                ModelComponentField.MODEL_ID,
                "model",
                ModelSchema.ModelField.MODEL_ID
            ),
            new ForeignKey(
                ModelComponentField.COMPONENT_ID,
                "component",
                ComponentSchema.ComponentField.COMPONENT_ID
            )
        );
    }
}