module.exports = ({ DataTypes, options }) => {
  return {
    model: {
      leaseKey: {
        type: DataTypes.STRING(128),
        allowNull: false,
        field: 'lease_key'
      },
      level: {
        type: DataTypes.STRING(8),
        allowNull: false
      },
      nextWindowStart: {
        type: DataTypes.DATE,
        allowNull: false,
        field: 'next_window_start'
      }
    },
    options: {
      indexes: [
        {
          name: `idx${options.prefix || ''}${options.modelPrefix || ''}_aggregation_watermark_unique`,
          unique: true,
          fields: ['lease_key', 'level']
        }
      ]
    }
  };
};
