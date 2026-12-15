using System.Text;

namespace Zlink.Framework.Runtime;

internal static class ZLinkUtf8ByteComparer
{
    internal static readonly IComparer<string> Instance = Comparer<string>.Create(Compare);

    private static int Compare(string left, string right)
    {
        // UTF-8 preserves Unicode scalar order. Rune enumeration uses the same
        // replacement character as Encoding.UTF8 for unpaired surrogates.
        var leftRunes = left.EnumerateRunes();
        var rightRunes = right.EnumerateRunes();
        while (leftRunes.MoveNext())
        {
            if (!rightRunes.MoveNext())
                return 1;
            var comparison = leftRunes.Current.Value.CompareTo(rightRunes.Current.Value);
            if (comparison != 0)
                return comparison;
        }
        return rightRunes.MoveNext() ? -1 : 0;
    }
}
