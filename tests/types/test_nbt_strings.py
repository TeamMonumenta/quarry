# -*- coding: utf-8 -*-
import gzip
import os.path
from quarry.types.nbt import *
TagCompound.preserve_order = True # for testing purposes.


stringtest_path = os.path.join(os.path.dirname(__file__), "stringtest.nbt")


stringtest_alt_repr = u"""
TAG_Compound(""): 4 entries
{
  TAG_String("empty"): ""
  TAG_String("hello_world"): "Hello world!"
  TAG_String("null"): "\x00"
  TAG_String("surrogate_pair"): "\U0001f30a"
}
"""


def test_empty_encode():
    assert TagString(u'').to_bytes() == b'\x00\x00'


def test_hello_world_encode():
    assert TagString(u'Hello world!').to_bytes() == b'\x00\x0cHello world!'


def test_null_encode():
    assert TagString(u'\0').to_bytes() == b'\x00\x02\xc0\x80'


def test_surrogate_pair_encode():
    assert TagString(u'\U0001f30a').to_bytes() == b'\x00\x06\xed\xa0\xbc\xed\xbc\x8a'

def test_stringtest_alt_repr():
    stringtest = NBTFile.load(stringtest_path).root_tag
    assert alt_repr(stringtest) == stringtest_alt_repr.strip()


def test_fast_paths_match_mutf8():
    import random
    from mutf8.mutf8 import encode_modified_utf8, decode_modified_utf8
    from quarry.types.nbt import _decode_java_utf8, _encode_java_utf8

    def same(function, reference, arg):
        try:
            expected = ("ok", reference(arg))
        except Exception as ex:
            expected = ("error", type(ex))
        try:
            got = ("ok", function(arg))
        except Exception as ex:
            got = ("error", type(ex))
        # The fast paths may raise a different exception type, but must fail exactly when the reference fails
        assert got[0] == expected[0], arg
        if got[0] == "ok":
            assert got[1] == expected[1], arg

    rng = random.Random(1)
    alphabet = ["a", "Z", " ", "\u00a7", "\u00e9", "\u2764", "\uffff", "\u0000", "\U0001f30a", "\U0010ffff", "\ud83c", "\udf0a"]
    for _ in range(20000):
        text = "".join(rng.choice(alphabet) for _ in range(rng.randrange(0, 8)))
        same(_encode_java_utf8, encode_modified_utf8, text)
        try:
            encoded = encode_modified_utf8(text)
        except Exception:
            continue
        same(_decode_java_utf8, decode_modified_utf8, encoded)
    for _ in range(20000):
        raw = bytes(rng.choice([0x00, 0x41, 0x7f, 0x80, 0xa7, 0xbf, 0xc0, 0xc2, 0xe2, 0xed, 0xa0, 0xf0, 0xf4, 0xff])
                    for _ in range(rng.randrange(0, 6)))
        same(_decode_java_utf8, decode_modified_utf8, raw)
