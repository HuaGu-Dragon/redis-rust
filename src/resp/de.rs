#![allow(unused)]

use std::ops::{AddAssign, MulAssign};

use serde::{
    Deserialize,
    de::{self, SeqAccess},
};

use crate::resp::error::{Error, Result};

pub struct Deserializer<'de> {
    input: &'de str,
}

impl<'de> Deserializer<'de> {
    pub fn from_str(input: &'de str) -> Self {
        Deserializer { input }
    }
}

pub fn from_str<'a, T>(s: &'a str) -> Result<(T, usize)>
where
    T: Deserialize<'a>,
{
    let mut deserializer = Deserializer::from_str(s);
    let t = T::deserialize(&mut deserializer)?;
    let consumed = s.len() - deserializer.input.len();
    Ok((t, consumed))
}

impl<'de> Deserializer<'de> {
    // Look at the first character in the input without consuming it.
    fn peek_char(&mut self) -> Result<char> {
        self.input.chars().next().ok_or(Error::Eof)
    }

    // Consume the first character in the input.
    fn next_char(&mut self) -> Result<char> {
        let ch = self.peek_char()?;
        self.input = &self.input[ch.len_utf8()..];
        Ok(ch)
    }

    // Parse a group of decimal digits as an unsigned integer of type T.
    fn parse_unsigned<T>(&mut self) -> Result<T>
    where
        T: AddAssign<T> + MulAssign<T> + From<u8>,
    {
        let mut int = match self.next_char()? {
            ch @ '0'..='9' => T::from(ch as u8 - b'0'),
            _ => {
                return Err(Error::ExpectedInteger);
            }
        };
        loop {
            match self.input.chars().next() {
                Some(ch @ '0'..='9') => {
                    self.input = &self.input[1..];
                    int *= T::from(10);
                    int += T::from(ch as u8 - b'0');
                }
                Some('\r') => {
                    self.input = &self.input[2..];
                    return Ok(int);
                }
                _ => return Err(Error::Syntax),
            }
        }
    }

    fn parse_string(&mut self) -> Result<&'de str> {
        match self.next_char()? {
            '+' => self.parse_simple_string(),
            '$' => self.parse_bulk_string(),
            _ => Err(Error::ExpectedString),
        }
    }

    fn parse_simple_string(&mut self) -> Result<&'de str> {
        match self.input.find("\r\n") {
            Some(len) => {
                let result = &self.input[..len];
                self.input = &self.input[len.saturating_add(2)..];
                Ok(result)
            }
            None => Err(Error::Eof),
        }
    }

    fn parse_bulk_string(&mut self) -> Result<&'de str> {
        let len = self.parse_unsigned()?;

        let result = &self.input[..len];
        self.input = &self.input[len.saturating_add(2)..];
        Ok(result)
    }
}

impl<'de> de::Deserializer<'de> for &mut Deserializer<'de> {
    type Error = Error;

    fn deserialize_any<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        match self.peek_char()? {
            '+' | '$' => self.deserialize_str(visitor),
            '*' => self.deserialize_seq(visitor),
            // ([+|-]<number>\r\n
            ':' => self.deserialize_u64(visitor),
            _ => Err(Error::Syntax),
        }
    }

    fn deserialize_bool<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_i8<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_i16<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_i32<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_i64<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_u8<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_u16<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_u32<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_u64<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        assert_eq!(self.next_char()?, ':');
        if self.peek_char()? == '+' {
            self.next_char()?;
        }

        visitor.visit_u64(self.parse_unsigned()?)
    }

    fn deserialize_f32<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_f64<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_char<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_str<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        visitor.visit_borrowed_str(self.parse_string()?)
    }

    fn deserialize_string<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_bytes<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_byte_buf<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_option<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_unit<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_unit_struct<V>(self, name: &'static str, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_newtype_struct<V>(self, name: &'static str, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_seq<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        // *<number-of-elements>\r\n<element-1>...<element-n>
        if self.next_char()? == '*' {
            let len = self.parse_unsigned()?;
            visitor.visit_seq(RespAccess::new(self, len))
        } else {
            Err(Error::ExpectedArray)
        }
    }

    fn deserialize_tuple<V>(self, len: usize, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_tuple_struct<V>(
        self,
        name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_map<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_struct<V>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_enum<V>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_identifier<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }

    fn deserialize_ignored_any<V>(self, visitor: V) -> Result<V::Value>
    where
        V: de::Visitor<'de>,
    {
        todo!()
    }
}

struct RespAccess<'a, 'de: 'a> {
    de: &'a mut Deserializer<'de>,
    len: usize,
}

impl<'a, 'de: 'a> RespAccess<'a, 'de> {
    fn new(de: &'a mut Deserializer<'de>, len: usize) -> Self {
        Self { de, len }
    }
}

impl<'a, 'de> SeqAccess<'de> for RespAccess<'a, 'de> {
    type Error = Error;

    fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>>
    where
        T: de::DeserializeSeed<'de>,
    {
        if self.len == 0 {
            return Ok(None);
        }

        self.len -= 1;

        seed.deserialize(&mut *self.de).map(Some)
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.len)
    }
}

#[test]
fn test_simple_str() {
    assert_eq!("OK", from_str::<&'static str>("+OK\r\n").unwrap().0);
}

#[test]
fn test_bulk_str() {
    assert_eq!("", from_str::<&'static str>("$0\r\n\r\n").unwrap().0);

    assert_eq!(
        "hello",
        from_str::<&'static str>("$5\r\nhello\r\n").unwrap().0
    );
}

#[test]
fn test_array() {
    let v: Vec<&str> = vec![];
    assert_eq!(v, from_str::<Vec<&'static str>>("*0\r\n").unwrap().0);

    assert_eq!(
        &["hello", "world"],
        from_str::<Vec<&'static str>>("*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n")
            .unwrap()
            .0
            .as_slice()
    );
}

#[test]
fn test_enum() {
    #[derive(Deserialize, PartialEq, Debug)]
    #[serde(untagged)]
    enum E<'a> {
        #[serde(borrow)]
        String(&'a str),
        PositiveInteger(usize),
        Array(Vec<E<'a>>),
    }

    let j = "+OK\r\n";
    let expected = E::String("OK");
    assert_eq!(expected, from_str(j).unwrap().0);

    let j = "$0\r\n\r\n";
    let expected = E::String("");
    assert_eq!(expected, from_str(j).unwrap().0);

    let j = "$5\r\nhello\r\n";
    let expected = E::String("hello");
    assert_eq!(expected, from_str(j).unwrap().0);

    let j = "*0\r\n";
    let expected = E::Array(Vec::new());
    assert_eq!(expected, from_str(j).unwrap().0);

    let j = ":0\r\n";
    let expected = E::PositiveInteger(0);
    assert_eq!(expected, from_str(j).unwrap().0);

    let j = ":1000\r\n";
    let expected = E::PositiveInteger(1000);
    assert_eq!(expected, from_str(j).unwrap().0);

    let j = "*2\r\n$5\r\nhello\r\n$5\r\nworld\r\n";
    let expected = E::Array(vec![E::String("hello"), E::String("world")]);
    assert_eq!(expected, from_str(j).unwrap().0);
}
