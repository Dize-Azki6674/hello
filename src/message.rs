pub enum Message<T> {
    Some(T),
    Terminate,
}

impl <T> Message<T> {
    pub fn is_terminate(&self) -> bool {
        match self {
            Message::Some(_) => false,
            Message::Terminate => true
        }
    }

    #[expect(dead_code)]
    /*pub*/ fn is_some(&self) -> bool {
        match self {
            Message::Some(_) => true,
            Message::Terminate => false
        }
    }

    pub fn unwrap(self) -> T {
        match self {
            Message::Some(item) => item,
            Message::Terminate => panic!("Message has no job")
        }
    }
}