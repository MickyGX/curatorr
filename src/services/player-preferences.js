import {setUserTrackRating} from '../db.js';
export function playerRatingChoice(change) {
 const fields=Object.keys(change);
 if(fields.length!==1||!['rating','favourite'].includes(fields[0])||('rating'in change&&(!Number.isInteger(change.rating)||change.rating<0||change.rating>5))||('favourite'in change&&typeof change.favourite!=='boolean'))throw new TypeError('Choose a rating from 0 to 5 or a favourite state.');
 return 'rating'in change?change.rating:(change.favourite?5:0);
}
export function playerPreferences(rating) {
 const stars=Math.max(0,Math.min(5,(Number(rating)||0)/2));
 return {rating:stars,favourite:stars===5};
}
export function rememberPlayerRating(db,user,key,rating) {
 setUserTrackRating(db,user,key,rating);
 return playerPreferences(rating);
}
