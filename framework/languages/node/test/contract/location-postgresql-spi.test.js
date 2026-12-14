const { locationContract, relocationContract } = require('./helpers/provider-spi-contract');
const { postgresqlFixture } = require('./helpers/postgresql-fixture');

locationContract('postgresql', postgresqlFixture);
relocationContract('postgresql', postgresqlFixture);
