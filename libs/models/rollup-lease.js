module.exports = ({ DataTypes, options }) => {
  return {
    model: {
      leaseKey: {
        type: DataTypes.STRING(128),
        allowNull: false,
        unique: true,
        field: 'lease_key'
      },
      ownerInstanceId: {
        type: DataTypes.STRING(128),
        allowNull: true,
        field: 'owner_instance_id'
      },
      expiresAt: {
        type: DataTypes.DATE,
        allowNull: false,
        field: 'expires_at',
        defaultValue: DataTypes.NOW
      }
    },
    options: {
      indexes: [
        {
          name: `idx${options.prefix || ''}${options.modelPrefix || ''}_rollup_lease_key`,
          unique: true,
          fields: ['lease_key']
        }
      ]
    }
  };
};
