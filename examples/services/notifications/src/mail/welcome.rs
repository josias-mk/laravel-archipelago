use laravel::mail::{Mailable, Message};
use laravel::view::{data, view};

pub struct Welcome {
    pub name: String,
    pub locale: String,
}

impl Mailable for Welcome {
    fn build(&self) -> laravel::Result<Message> {
        let (subject, template) = match self.locale.as_str() {
            "fr" => ("Bienvenue", "mail.welcome-fr"),
            _ => ("Welcome", "mail.welcome-en"),
        };

        Ok(Message::new()
            .subject(subject)
            .view(view(template, data! { name => self.name })))
    }
}
