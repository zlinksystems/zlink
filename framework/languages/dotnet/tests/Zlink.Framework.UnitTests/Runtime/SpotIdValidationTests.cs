using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class SpotIdValidationTests
{
    [Fact]
    public void CallerProvidedEntrySpotIdIsRejectedBeforeRuntimeAdmission()
    {
        const string suffix = "-entry-00000000-0000-4000-8000-000000000001";
        foreach (var prefix in new[] { "host", new string('a', 64), "a-entry-b" })
        {
            var spotId = prefix + suffix;
            var error = Assert.Throws<ZLinkFrameworkException>(() =>
                ZLinkSpotId.RequireCallerProvided(spotId, nameof(spotId))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, error.Kind);
        }

        foreach (
            var id in new[]
            {
                suffix,
                new string('a', 65) + suffix,
                "a/b" + suffix,
                "a\nb" + suffix,
                "host" + suffix + "\n",
                "host-entry-00000000-0000-3000-8000-000000000001",
                "host-entry-00000000-0000-4000-A000-000000000001",
            }
        )
        {
            Assert.Equal(id, ZLinkSpotId.RequireCallerProvided(id, nameof(id)));
        }
    }
}
