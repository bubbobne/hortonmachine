package org.hortonmachine.hmachine.geoframe.io.database.tables.implementation;

import java.util.List;

import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.SimpleAbstractSchema;
import org.hortonmachine.hmachine.geoframe.io.database.tables.definition.TableField;


/**
 * Defines the catalog of computational components available
 * for hydrological model construction.
 *
 * <p>Each record represents a specific version of a computational
 * component that can be instantiated and connected to other
 * components to build a hydrological model.
 *
 * <p>Each component should provide a self-description mechanism
 * exposing its metadata, input and output variables, parameters,
 * units of measurement and computational signature.
 *
 * <p>The component metadata can be automatically retrieved through
 * Java reflection or a dedicated self-description interface.
 *
 * <p>A component can be instantiated multiple times within the
 * same model or reused across different models.
 *
 * <p>Parameter definitions and input/output variables are stored
 * in separate tables to preserve database normalization.
 */
public class ComponentSchema extends SimpleAbstractSchema {

    public ComponentSchema() {
        super("component", ComponentField.class);
    }

    public enum ComponentField implements TableField {

        COMPONENT_ID("component_id", Long.class), //
        COMPONENT_NAME("component_name", String.class), //
        DESCRIPTION("description", String.class), //
        SIGNATURE("signature", String.class), //
        VERSION("version", String.class) //
        ;

        private final String columnName;
        private final Class<?> javaType;

        ComponentField(String columnName, Class<?> javaType) {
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
        return List.of(ComponentField.COMPONENT_ID);
    }

    @Override
    protected List<ForeignKey> foreignKeys() {
        return List.of();
    }
}