# The order reproductions on the product source before the change
. $D/lib.sh; build
node --test --test-reporter=spec test/contract/instance-message-order.test.js
