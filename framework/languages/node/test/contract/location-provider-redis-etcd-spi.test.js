const { locationContract, relocationContract } = require('./helpers/provider-spi-contract');
const { redisFixture, etcdFixture } = require('./helpers/redis-etcd-fixture');

locationContract('redis', redisFixture);
relocationContract('redis', redisFixture);
locationContract('etcd', etcdFixture);
