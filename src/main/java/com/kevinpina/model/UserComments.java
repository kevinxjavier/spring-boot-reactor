package com.kevinpina.model;

import lombok.ToString;

@ToString
public class UserComments {

	private User user;
	private Comments comments;
//	private Comentarios comments;
	
	public UserComments(User user, Comments comments) {
		this.user = user;
		this.comments = comments;
	}
	
}
