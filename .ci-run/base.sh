# The order reproductions on the product source before the change
git apply -R $D/product.patch || exit 1
. $D/lib.sh; build
node --test --test-reporter=spec test/contract/instance-message-order.test.js
